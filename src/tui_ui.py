import sys
import time
from typing import Any

from consts import MEGA_BYTES

RED = "\x1b[31m"
GREEN = "\x1b[32m"
RESET = "\x1b[0m"


class TuiUI:
    _FILLED_BAR = "█"
    _EMPTY_BAR = "░"
    _PROGRESS_BAR_LENGTH = 25

    def __init__(self, refresh_interval: float = 0.1, is_debug: bool = False) -> None:
        self._is_debug = is_debug
        self._refresh_interval = refresh_interval
        self.update_next_render_at()
        self._debug_context: dict[str, Any] = {}
        self._frame_line_breaks = 0

    def set_debug_context(self, slug: str, message: Any) -> None:
        self._debug_context[slug] = message

    def report_abort(self) -> None:
        print(f"\n\n{RED}Тест остановлен{RESET}")

    def update_next_render_at(self) -> None:
        self._next_render_at = time.perf_counter() + self._refresh_interval

    def report_progress(
        self,
        percentage: float,
        bytes_read: int,
        bits_per_second: float,
        num_workers: int,
        force: bool = False,
    ) -> None:
        if not force and self._next_render_at > time.perf_counter():
            return

        self.update_next_render_at()
        # TODO: Прочитано / Загружено
        frame = (
            f"{self._generate_progress_bar(percentage)}    "
            f"Прочитано: {bytes_read / MEGA_BYTES:0.2f} МБ, "
            f"Скорость: {bits_per_second / MEGA_BYTES:0.2f} Мбит/с"
        )
        if self._is_debug and self._debug_context:
            frame += "\n\n ===== Доп сведения ===="
            for key, value in self._debug_context.items():
                frame += f"\n{key}: {value}"

        up = f"\x1b[{self._frame_line_breaks}A" if self._frame_line_breaks else ""
        # Erase from column two to avoid archiving the frame in tmux scrollback.
        clear = f"\r{up}\x1b[C\x1b[J\r"
        # No auto-wrap: each explicit newline advances exactly one row.
        print(f"{clear}\x1b[?7l{frame}\x1b[?7h", end="", flush=True)
        self._frame_line_breaks = frame.count("\n")

    def finish(self) -> None:
        print(f"\n\n{GREEN}КОНЕЦ{RESET}")

    def report_error(self, error: Exception) -> None:
        print(f"\n\nОшибка: {error}", file=sys.stderr)

    def _generate_progress_bar(self, percentage: float) -> str:
        filled_bars_length = int(percentage * self._PROGRESS_BAR_LENGTH / 100)
        empty_bars_length = self._PROGRESS_BAR_LENGTH - filled_bars_length

        return f"[{self._FILLED_BAR * filled_bars_length}{self._EMPTY_BAR * empty_bars_length}]"
