from typing import Any, Protocol


class UI(Protocol):
    def set_debug_context(self, slug: str, message: Any) -> None: ...
    def report_progress(
        self,
        percentage: float,
        bytes_read: int,
        bits_per_second: float,
        num_workers: int,
        force: bool = False,
    ) -> None: ...
    def finish(self) -> None: ...
