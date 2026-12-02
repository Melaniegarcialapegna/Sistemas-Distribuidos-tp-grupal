from common.message_protocol.internal import TLVSerializer
from common.message_protocol.msgtype import DisconnectMessageType, EOFMessageType
from common.persistence import StateManager


class MessageHandler:
    def __init__(self, client_id, state_dir=None, snapshot_every=1000):
        self.client_id = client_id
        self.sent_batches = 0
        self.state_dir = state_dir
        self.snapshot_every = snapshot_every
        self.state_manager = None

    def recover_state(self):
        if not self.state_dir:
            return
        self.state_manager = StateManager(self.state_dir, self.snapshot_every)
        snapshot, deltas = self.state_manager.start()
        value = snapshot.get("sent_batches", 0) if snapshot else 0
        for delta in deltas:
            value = max(value, delta.get("sent_batches", 0))
        self.sent_batches = value

    def save_state(self):
        if self.state_manager is None:
            return
        self.state_manager.append(
            self.client_id,
            self.sent_batches,
            {"sent_batches": self.sent_batches},
        )
        if self.state_manager.should_snapshot():
            self.state_manager.create_snapshot(lambda: {"sent_batches": self.sent_batches})

    def close_state(self):
        if self.state_manager is not None:
            self.state_manager.close()
            self.state_manager = None

    def serialize_raw_batch(self, raw_bytes):
        seq = self.sent_batches
        self.sent_batches += 1
        return self._batch(raw_bytes,seq)          

    def serialize_eof_message(self):
        return self._eof(self.sent_batches)

    def serialize_disconnect_message(self):
        return self._disconnect()

    # Helpers

    def _batch(self, raw_bytes,seq):
        return TLVSerializer.serialize_raw_batch(raw_bytes, self.client_id, seq)

    def _eof(self, count):
        return TLVSerializer.serialize_message(EOFMessageType([count], self.client_id))

    def _disconnect(self):
        return TLVSerializer.serialize_message(DisconnectMessageType([], self.client_id))
