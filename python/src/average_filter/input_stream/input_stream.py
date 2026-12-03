import logging
from common import message_protocol

class InputStream:
    def __init__(self, name, coordinator, process_data, sequence_aware=False, on_disconnect=None, on_batch_end=None, on_batch_start=None):
        self.name = name
        self.coordinator = coordinator
        self._process_data = process_data
        self.sequence_aware = sequence_aware
        self.current_batch_id = None
        self.on_disconnect = on_disconnect
        self.on_batch_end = on_batch_end
        self.on_batch_start = on_batch_start

    def handle_message(self, raw,ack,nack):
        try:
            message = message_protocol.internal.TLVDeserializer.deserialize_message(raw)
            message.visit(self)
            ack()
        except Exception as e:
            logging.exception(f"[{self.name}] Error while handling message: {e}")
            nack()

    # Vuelvo a definir los visitors
    def visit_data(self, data_message):
        if self.sequence_aware:
            raise ValueError(f"[{self.name}] Expected a batch with a sequence ID")
        self._process_data(data_message.from_client_id, data_message.payload)
        self.coordinator.on_data_processed(data_message.from_client_id, 1)
 
    def visit_batch(self, batch_message):
        client_id = batch_message.from_client_id
        batch_id = batch_message.batch_id
        self.current_batch_id = batch_id
        try: 
            if self.sequence_aware:
                if self.coordinator.already_processed(client_id, batch_id):
                    self.coordinator.on_batch_processed(client_id, batch_id)
                    return
                if self.on_batch_start is not None:
                    self.on_batch_start(client_id)
                for payload in batch_message.payload:
                    self._process_data(client_id, payload)
                if self.on_batch_end is not None:
                    self.on_batch_end(client_id)
                self.coordinator.on_batch_processed(client_id, batch_id)
                return

            for payload in batch_message.payload:
                self._process_data(batch_message.from_client_id, payload)
            if self.on_batch_end is not None:
                self.on_batch_end(client_id)
            self.coordinator.on_data_processed(
                batch_message.from_client_id, len(batch_message.payload)
            )
        finally:
            self.current_batch_id = None
 
    def visit_eof(self, eof_message):
        replica_id = str(eof_message.payload[1]) if len(eof_message.payload) > 1 else None
        self.coordinator.on_eof(eof_message.from_client_id, eof_message.payload[0], replica_id)
 
    def visit_control(self, control_message):
        self.coordinator.on_control(
            control_message.payload, control_message.from_client_id
        ) 

    def visit_disconnect(self, disconnect_message):
        if self.on_disconnect:
            self.on_disconnect(disconnect_message)