class FinishedClientsTracker:
    """
    Rastrea clientes finalizados usando un watermark creciente (`min_active_client`)
    y un conjunto acotado (`finished`) solo para los finalizados fuera de orden.
    """

    def __init__(self, min_active_client: int = 1):
        self.min_active_client = int(min_active_client)
        self.finished: set[int] = set()

    def is_finished(self, client_id: int) -> bool:
        return client_id < self.min_active_client or client_id in self.finished

    def mark_finished(self, client_id: int) -> None:
        if client_id < self.min_active_client:
            return
        self.finished.add(client_id)
        self._compact()

    def _compact(self) -> None:
        while self.min_active_client in self.finished:
            self.finished.remove(self.min_active_client)
            self.min_active_client += 1

    def to_dict(self) -> dict:
        return {
            "min_active_client": self.min_active_client,
            "finished": sorted(self.finished),
        }

    def restore(self, min_active_client=None, finished_ids=()) -> None:
        self.min_active_client = 1 if min_active_client is None else int(min_active_client)
        self.finished = {int(c) for c in finished_ids if int(c) >= self.min_active_client}
        self._compact()
