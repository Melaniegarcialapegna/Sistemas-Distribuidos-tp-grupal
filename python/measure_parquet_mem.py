import argparse
import ctypes
import gc
import glob
import multiprocessing
import os
import sys
import time
import tracemalloc

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "src")))

from common.message_protocol import external

USABLE_COLUMNS = external.USABLE_COLUMNS


def read_mem_mb():
    """
    Lee /proc/self/smaps (solo Linux) para obtener la memoria física residente (RSS)
    real del proceso actual:
      - rss_kb: suma de todas las regiones de memoria mapeadas en RAM (código, librerías .so,
        stack y heap de Python + C/C++).
      - arrow_kb: subconjunto de ese RSS total que corresponde exclusivamente a los archivos
        compartidos (.so) de Arrow y Parquet (código nativo mapeado, NO el heap alocado).
    """
    rss_kb = 0
    arrow_kb = 0
    is_arrow = False
    with open("/proc/self/smaps") as f:
        for line in f:
            parts = line.split()
            # Cada bloque de /proc/self/smaps empieza con un rango de direcciones: "<inicio>-<fin> ..."
            if parts and "-" in parts[0] and " " in line:
                is_arrow = ("arrow" in line or "parquet" in line)
            elif line.startswith("Rss:"):
                kb = int(parts[1])
                rss_kb += kb
                if is_arrow:
                    arrow_kb += kb
    return rss_kb / 1024.0, arrow_kb / 1024.0


def log_mem(label):
    """
    Imprime en una misma línea:
      1. RSS total (RAM real total del proceso según el kernel).
      2. Libs arrow/parquet (porción del RSS que ocupan solo los .so nativos de Arrow/Parquet).
      3. Python vivo y pico (objetos Python vivos rastreados por tracemalloc; excluye C/C++).
    """
    rss, arrow = read_mem_mb()
    py_cur, py_peak = tracemalloc.get_traced_memory() if tracemalloc.is_tracing() else (0, 0)
    print(
        f"[{label}] RSS total: {rss:.1f} MB | Libs arrow/parquet: {arrow:.1f} MB | "
        f"Python vivo: {py_cur / 1048576:.2f} MB (pico: {py_peak / 1048576:.2f} MB)",
        flush=True,
    )


def try_malloc_trim():
    """
    Llama a malloc_trim(0) de glibc para pedirle al allocator del sistema que devuelva
    al kernel las páginas libres del heap que quedaron retenidas por fragmentación.
    No afecta al pool interno jemalloc de PyArrow ni a librerías .so mapeadas.
    """
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def _run_parquet_work(input_dir, batch_size, prefix=""):
    """
    Replica la lectura de Parquet y serialización de batches que hace el cliente.
    """
    # tracemalloc rastrea únicamente las asignaciones de objetos en el heap de Python
    # (no ve buffers internos en C++ de PyArrow ni páginas retenidas por glibc/jemalloc).
    tracemalloc.start()
    print(f"{prefix}--- Midiendo memoria base antes de importar pyarrow ---", flush=True)
    log_mem(f"{prefix}Inicio (sin pyarrow)")

    # Al importar pyarrow, se mapean en memoria las librerías nativas (.so) de Arrow/Parquet
    # y dependencias como numpy. CPython nunca descarga estos .so hasta que termina el proceso.
    import pyarrow as pa
    from pyarrow.parquet import ParquetFile

    print(f"{prefix}--- Post import: la diferencia en RSS es el costo fijo de cargar la librería ---", flush=True)
    log_mem(f"{prefix}Post import pyarrow.parquet")

    parquet_files = sorted(glob.glob(os.path.join(input_dir, "*.parquet")))
    if not parquet_files:
        raise FileNotFoundError(f"No .parquet files found in {input_dir}")

    print(f"{prefix}--- Leyendo {len(parquet_files)} archivos Parquet en batches de {batch_size} filas ---", flush=True)
    rows_total = 0
    for parquet_file in parquet_files:
        parquet = ParquetFile(parquet_file)
        for batch in parquet.iter_batches(batch_size=batch_size, columns=USABLE_COLUMNS, use_threads=False):
            # Extracción por columna evitando armar dicts por cada fila
            cols = []
            for col_name in USABLE_COLUMNS:
                col_vals = batch.column(col_name).to_pylist()
                if col_name == "in_language":
                    col_vals = [v.get("identifier", "") if isinstance(v, dict) else v for v in col_vals]
                elif col_name == "image":
                    col_vals = [v.get("content_url", "") if isinstance(v, dict) else v for v in col_vals]
                cols.append(col_vals)

            raw_msg = external.serialize_article_record_batch(zip(*cols))
            rows_total += batch.num_rows
            del raw_msg, cols
        del parquet
        # Libera al SO los buffers que el memory pool de Arrow marcó como no usados
        pa.default_memory_pool().release_unused()
        log_mem(f"{prefix}Post {os.path.basename(parquet_file)} ({rows_total} filas)")

    print(f"\n{prefix}--- Fin de lectura: forzando recolección de basura y limpieza de pools ---", flush=True)
    # gc.collect() libera referencias cíclicas en Python; release_unused() pide a Arrow liberar buffers
    gc.collect()
    pa.default_memory_pool().release_unused()
    log_mem(f"{prefix}Post gc.collect + release_unused")

    # malloc_trim(0) muestra cuánta RAM era heap libre retenido por glibc
    try_malloc_trim()
    log_mem(f"{prefix}Post malloc_trim(0) (devuelve páginas libres de glibc al SO)")

    # Snapshot de tracemalloc para demostrar qué líneas de Python mantienen objetos vivos
    snap = tracemalloc.take_snapshot()
    print(f"\n{prefix}Top 5 líneas con memoria Python viva (si es solo importlib/enum, tu código no retiene nada):")
    for stat in snap.statistics("lineno")[:5]:
        print(f"  {stat}")


def _run_case(input_dir, batch_size, wait_seconds, use_subprocess, result_queue=None):
    """
    Ejecuta un caso completo (mismo proceso o subproceso) y opcionalmente devuelve
    métricas resumen en `result_queue` para comparar ambos en procesos limpios.
    """
    t0 = time.monotonic()
    rss_start, _ = read_mem_mb()

    if use_subprocess:
        print("=== MODO SUBPROCESO (--subprocess) ===", flush=True)
        print("El proceso padre NO importa pyarrow; delega la lectura a un hijo 'spawn' que luego muere.", flush=True)
        log_mem("[Padre] Inicio (sin pyarrow)")
        # Se usa 'spawn' para que el hijo arranque limpio sin heredar estado del padre
        ctx = multiprocessing.get_context("spawn")
        proc = ctx.Process(
            target=_run_parquet_work,
            args=(input_dir, batch_size, "[Hijo] "),
        )
        proc.start()
        proc.join()
        print("\n=== El subproceso hijo terminó: el SO recuperó el 100% de su memoria nativa ===", flush=True)
        log_mem("[Padre] Post exit del hijo")
    else:
        print("=== MODO MISMO PROCESO (sin --subprocess) ===", flush=True)
        print("Todo corre en el mismo proceso: las libs .so de Arrow y sus arenas quedan cargadas al terminar.", flush=True)
        _run_parquet_work(input_dir, batch_size)

    rss_post_work, arrow_post_work = read_mem_mb()

    print(f"\nManteniendo el proceso principal vivo {wait_seconds}s para observar si el RSS cambia...", flush=True)
    for sec in range(1, wait_seconds + 1):
        time.sleep(1)
        if sec % 3 == 0 or sec == wait_seconds:
            log_mem(f"Espera +{sec}s")

    rss_end, arrow_end = read_mem_mb()
    elapsed = time.monotonic() - t0
    if result_queue is not None:
        result_queue.put({
            "mode": "Subproceso (--subprocess)" if use_subprocess else "Mismo proceso",
            "rss_start": rss_start,
            "rss_post_work": rss_post_work,
            "arrow_post_work": arrow_post_work,
            "rss_end": rss_end,
            "arrow_end": arrow_end,
            "elapsed": elapsed,
        })


def main():
    default_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "datasets/pruebas"))
    parser = argparse.ArgumentParser(description="Mide memoria al leer archivos Parquet.")
    parser.add_argument("input_dir", nargs="?", default=default_dir)
    parser.add_argument("batch_size", nargs="?", type=int, default=1000)
    parser.add_argument("wait_seconds", nargs="?", type=int, default=15)
    parser.add_argument(
        "--subprocess",
        action="store_true",
        help="Ejecuta la lectura de Parquet en un subproceso hijo (spawn) y mide el RSS del padre.",
    )
    parser.add_argument(
        "--compare",
        action="store_true",
        help="Corre ambos casos secuencialmente en 2 procesos limpios e imprime una tabla comparativa.",
    )
    args = parser.parse_args()

    if args.compare:
        ctx = multiprocessing.get_context("spawn")
        q = ctx.Queue()
        results = []
        for use_sub in (False, True):
            print("\n" + "=" * 72, flush=True)
            p = ctx.Process(
                target=_run_case,
                args=(args.input_dir, args.batch_size, args.wait_seconds, use_sub, q),
            )
            p.start()
            p.join()
            results.append(q.get())

        print("\n" + "=" * 72)
        print("COMPARACIÓN FINAL (cada caso corrió en un proceso limpio distinto):")
        print(f"{'Modo':<28} {'Inicio':>9} {'Post-trabajo':>13} {'Post-espera':>12} {'Libs Arrow':>11} {'Tiempo':>8}")
        for r in results:
            print(
                f"{r['mode']:<28} "
                f"{r['rss_start']:>7.1f}MB "
                f"{r['rss_post_work']:>11.1f}MB "
                f"{r['rss_end']:>10.1f}MB "
                f"{r['arrow_end']:>9.1f}MB "
                f"{r['elapsed']:>6.2f}s"
            )
    else:
        _run_case(args.input_dir, args.batch_size, args.wait_seconds, args.subprocess)


if __name__ == "__main__":
    main()
