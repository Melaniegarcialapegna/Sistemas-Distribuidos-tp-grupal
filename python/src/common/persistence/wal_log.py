from common.message_protocol import tlv_protocol as tlv
import logging
import os
from pathlib import Path

class StateManager:
    SNAPSHOT_FILENAME = "snapshot.BIN"
    SNAPSHOT_TMP_FILENAME = "snapshot.BIN.tmp"
    WAL_FILENAME = "wal.log"

    def __init__(self, state_dir, snapshot_every):
        if snapshot_every <= 0:
            raise ValueError("snapshot_every must be a positive integer")

        self._state_dir = Path(state_dir)
        self._snapshot_path = self._state_dir / self.SNAPSHOT_FILENAME
        self._snapshot_tmp_path = self._state_dir / self.SNAPSHOT_TMP_FILENAME
        self._wal_path = self._state_dir / self.WAL_FILENAME
        self._snapshot_every = snapshot_every

        self._lsn = 0
        self._entries_since_snapshot = 0
        self._processed = set()  # {(client_id, batch_id)}
        self._wal_file = None

    def start(self):
        self._state_dir.mkdir(parents=True, exist_ok=True)
        snapshot_state = self._load_snapshot()
        wal_deltas = self._replay_wal()
        self._wal_file = open(self._wal_path, "ab")
        return snapshot_state, wal_deltas

    def already_processed(self, client_id, batch_id):
        return (client_id, batch_id) in self._processed

    def append(self, client_id, batch_id, delta):
        """Escribe un delta en el WAL y hace fsync. Registra el par como procesado."""
        if self._wal_file is None:
            raise RuntimeError("StateManager.start() must be called before append()")

        next_lsn = self._lsn + 1
        record = {
            "lsn": next_lsn,
            "client_id": client_id,
            "batch_id": batch_id,
            "delta": delta,
        }

        self._wal_file.write(tlv.serialize_dict(record))
        self._wal_file.flush()
        os.fsync(self._wal_file.fileno())

        self._lsn = next_lsn
        self._processed.add((client_id, batch_id))
        self._entries_since_snapshot += 1

    def should_snapshot(self):
        return self._entries_since_snapshot >= self._snapshot_every

    def create_snapshot(self, state_callback) -> None:
        """Crea un snapshot atómico del estado y trunca el WAL."""
        if self._wal_file is None:
            raise RuntimeError("StateManager.start() must be called before create_snapshot()")

        snapshot_payload = {
            "lsn": self._lsn,
            "processed_batches": [list(pair) for pair in self._processed],
            "state": state_callback(),
        }

        with open(self._snapshot_tmp_path, "wb") as tmp_file:
            tmp_file.write(tlv.serialize_dict(snapshot_payload))
            tmp_file.flush()
            os.fsync(tmp_file.fileno())

        os.replace(self._snapshot_tmp_path, self._snapshot_path)
        self._clean_wal()

    def close(self):
        if self._wal_file is not None:
            self._wal_file.flush()
            self._wal_file.close()
            self._wal_file = None

    def _load_snapshot(self):
        if not self._snapshot_path.exists():
            return None

        with open(self._snapshot_path, "rb") as f:
            raw = f.read()

        if not raw:
            return None
        parsed = tlv.deserialize_tlv(raw)
        if not parsed or not isinstance(parsed[0], dict):
            raise ValueError("Invalid snapshot TLV payload")
        data = parsed[0]

        self._lsn = data.get("lsn", 0)
        self._processed = {
            (pair[0], pair[1]) for pair in data.get("processed_batches", [])
        }
        return data.get("state")

    def _replay_wal(self):
        if not self._wal_path.exists():
            return []

        deltas = []
        valid_offset = 0
        truncated = False
        header_size = 1 + tlv.LENGTH_BYTES

        # abrir el archivo asi asegura que se lean N bytes en read(), si lee menos de N bytes, es EOF
        with open(self._wal_path, "rb") as wal_file:

            index = 0
            entry_num = 0
            while True:
                header = wal_file.read(header_size)
                if not header:
                    break  # fin del archivo
                entry_num += 1

                if len(header) < header_size:
                    logging.warning("Truncating incomplete WAL entry %d at offset %d", entry_num, index)
                    truncated = True
                    break

                type_byte = header[0]
                # si no es un dict, hay algo mal, truncamos el WAL
                if type_byte != tlv.TYPE_REPRESENTATIONS["DICT"]:
                    logging.warning("Truncating corrupt WAL entry %d (unexpected type %d at offset %d)", entry_num, type_byte, index)
                    truncated = True
                    break
                length = int.from_bytes(header[1:header_size], "big")
                end = index + header_size + length
                # si el final del entry es mayor que el tamaño total, truncamos el WAL
                data = wal_file.read(length)
                if len(data) < length:
                    logging.warning("Truncating incomplete WAL entry %d at offset %d", entry_num, index)
                    truncated = True
                    break

                try:
                    # extraemos el dict del WAL y lo deserializamos
                    record = tlv.deserialize_dict(data)
                    client_id = record["client_id"]
                    batch_id = record["batch_id"]
                    delta = record["delta"]
                    record_lsn = record["lsn"]
                except (ValueError, KeyError, TypeError, IndexError) as err:
                    # si hay un error al deserializar, truncamos el WAL y salimos
                    logging.warning("Truncating corrupt WAL entry %d at offset %d: %s", entry_num, index, err)
                    truncated = True
                    break

                # avanzamos el índice al final del entry y actualizamos el offset válido
                index = end
                valid_offset = end

                if record_lsn <= self._lsn:
                    continue
                self._lsn = max(self._lsn, record_lsn)
                self._processed.add((client_id, batch_id))
                self._entries_since_snapshot += 1
                deltas.append(delta)

        if truncated:
            with open(self._wal_path, "r+b") as wal_file:
                wal_file.truncate(valid_offset)
                wal_file.flush()
                os.fsync(wal_file.fileno())

        return deltas

    def _clean_wal(self):
        if self._wal_file is None:
            return
        self._wal_file.seek(0)
        self._wal_file.truncate(0)
        self._wal_file.flush()
        os.fsync(self._wal_file.fileno())
        self._entries_since_snapshot = 0