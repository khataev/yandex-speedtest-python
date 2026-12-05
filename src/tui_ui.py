import sys
import time
from queue import SimpleQueue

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
        self._debug_messages: SimpleQueue[str] = SimpleQueue()

    def debug_message(self, msg: str) -> None:
        if self._is_debug:
            self._debug_messages.put(msg)

    def _print_debug_messages(self) -> None:
        if self._debug_messages.empty():
            return

        output = "\r\x1b[2K"
        while not self._debug_messages.empty():
            output += f"{self._debug_messages.get()}\n"

        print(output, end="", flush=True)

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

        self._print_debug_messages()

        self.update_next_render_at()
        if self._is_debug:
            print(
                f"\r{self._generate_progress_bar(percentage)}    W: {num_workers}, Прочитано: {bytes_read / MEGA_BYTES:0.2f} МБ, Скорость: {bits_per_second / MEGA_BYTES:0.2f} Мбит/с",
                end="",
                flush=True,
            )
        else:
            print(
                f"\r{self._generate_progress_bar(percentage)}    Прочитано: {bytes_read / MEGA_BYTES:0.2f} МБ, Скорость: {bits_per_second / MEGA_BYTES:0.2f} Мбит/с",
                end="",
                flush=True,
            )

    def finish(self) -> None:
        print(f"\n\n{GREEN}КОНЕЦ{RESET}")

    def report_error(self, error: Exception) -> None:
        print(f"Ошибка: {error}", file=sys.stderr)

    def _generate_progress_bar(self, percentage: float) -> str:
        filled_bars_length = int(percentage * self._PROGRESS_BAR_LENGTH / 100)
        empty_bars_length = self._PROGRESS_BAR_LENGTH - filled_bars_length

        return f"[{self._FILLED_BAR * filled_bars_length}{self._EMPTY_BAR * empty_bars_length}]"
