from pathlib import Path

from common.persistence import StateManager


class Deduplicator:
    """Descarta batches ya vistos, por (client_id, seq). 
        Persistido con StateManager."""

    def __init__(self, state_dir, snapshot_every=500):
        self._state = StateManager(Path(state_dir) / "dedup", snapshot_every)

    def recover(self):
        self._state.start()

    def close(self):
        self._state.close()

    def is_duplicate(self, client_id, seq):
        return self._state.already_processed(client_id, seq)

    def mark_seen(self, client_id, seq):
        if self.is_duplicate(client_id, seq):
            return
        self._state.append(client_id, seq, {"op": "seen", "client_id": client_id, "seq": seq})
        if self._state.should_snapshot():
            self._state.create_snapshot(dict)