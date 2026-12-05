from typing import Protocol


class UI(Protocol):
    def debug_message(self, msg: str) -> None: ...
    def report_progress(
        self,
        percentage: float,
        bytes_read: int,
        bits_per_second: float,
        num_workers: int,
        force: bool = False,
    ) -> None: ...
    def finish(self) -> None: ...
