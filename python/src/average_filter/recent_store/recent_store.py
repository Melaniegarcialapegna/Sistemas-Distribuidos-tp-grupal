import os


class RecentStore:
    """
    Una carpeta con un archivo de texto por cliente. Cada batch de entrada se guarda como un bloque:

        #BEGIN 25
        https://en.wikipedia.org/wiki/Avoador,46
        https://en.wikipedia.org/wiki/Audi_100,30
        #END 25

    Las filas conservan el formato de siempre (url,length). Un bloque vale solo si tiene su #END:
    si el proceso cae a mitad de escritura el bloque queda sin cerrar y se ignora (el batch se reentrega).
    """

    def __init__(self, path):
        self.path = path
        self._files = {} #{client_id: file_path}
        os.makedirs(path, exist_ok=True)

    def append_batch(self, client_id, seq, rows):
        # El "\n" inicial separa este bloque de una posible linea cortada por una caida anterior
        text = "\n".join([f"\n#BEGIN {seq}"] + [f"{url},{length}" for url, length in rows] + [f"#END {seq}", ""])
        with open(self._get_file_path(client_id), "a", encoding="utf-8") as file:
            file.write(text)

    def read_batches(self, client_id):
        """Devuelve (seq, filas) de cada bloque completo; un seq repetido (reentrega) se devuelve una sola vez."""
        file_path = self._get_file_path(client_id)
        if not os.path.exists(file_path):
            return
        seen = set()
        current_seq, current_rows = None, []
        with open(file_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.rstrip("\n")
                if line.startswith("#BEGIN "):
                    current_seq, current_rows = line[len("#BEGIN "):], []   # un BEGIN descarta un bloque sin cerrar
                elif line.startswith("#END "):
                    if current_seq is not None and line[len("#END "):] == current_seq and current_seq not in seen:
                        seen.add(current_seq)
                        yield int(current_seq), current_rows
                    current_seq, current_rows = None, []
                elif current_seq is not None and line:
                    try:
                        url, length = line.rsplit(",", 1)
                        current_rows.append((url, int(length)))
                    except ValueError:
                        current_seq, current_rows = None, []                # linea corrupta: se descarta el bloque

    def delete(self, client_id):
        self._close(client_id)
        file_path = self._get_file_path(client_id)
        if os.path.exists(file_path):
            os.remove(file_path)

    def close_all(self):
        for client_id in self._files:
            self._close(client_id)

    #Helpers

    def _get_file_path(self, client_id):
        return os.path.join(self.path, f"recent_{client_id}.txt")

    def _close(self, client_id):
        f = self._files.pop(client_id, None)
        if f is not None:
            f.close()