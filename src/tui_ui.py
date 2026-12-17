import sys
import time
from typing import Any

from consts import MB

RED = "\x1b[31m"
GREEN = "\x1b[32m"
RESET = "\x1b[0m"


class TuiUI:
    _FILLED_BAR = "█"
    _EMPTY_BAR = "░"
    _PROGRESS_BAR_LENGTH = 25
    _SPINNER = tuple("⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏")

    def __init__(self, refresh_interval: float = 0.1, is_debug: bool = False) -> None:
        self._is_debug = is_debug
        self._refresh_interval = refresh_interval
        self.update_next_render_at()
        self._debug_context: dict[str, Any] = {}
        self._frame_line_breaks = 0
        self._arrow_frame = 0
        self._is_download: bool = True

    def print_latency_info(
        self, latency: float | None, mean_latency: float | None, jitter: float | None
    ) -> None:
        if latency is not None and mean_latency is not None and jitter is not None:
            bullet = "✅"
            value = f"{latency * 1000:0.1f}мc (avg: {mean_latency * 1000:0.1f}мc, jitter: {jitter * 1000:0.1f}мс)"

        else:
            bullet = "❌"
            value = "Не удалось определить"

        print(f"{bullet}  Задержка: {value}")

    def print_ip_info(self, slug: str, ip: str | None) -> None:
        bullet = "✅" if ip is not None else "❌"
        print(f"{bullet}  {slug}: {ip or 'Не удалось определить'}")

    def set_debug_context(self, slug: str, message: Any) -> None:
        self._debug_context[slug] = message

    def report_abort(self) -> None:
        print(f"\n\n{RED}❌ Тест остановлен ❌{RESET}")

    def update_next_render_at(self) -> None:
        self._next_render_at = time.perf_counter() + self._refresh_interval

    def set_is_download(self, is_download: bool) -> None:
        self._is_download = is_download

    def _progress_arrow(self) -> str:
        return self._SPINNER[self._arrow_frame % len(self._SPINNER)]

    def report_progress(
        self,
        percentage: float,
        bits_per_second: float,
        force: bool = False,
    ) -> None:
        if not force and self._next_render_at > time.perf_counter():
            return

        self.update_next_render_at()
        frame = (
            f"{self._progress_arrow()} "
            f"{self._generate_progress_bar(percentage)}    "
            f"{bits_per_second / MB:0.2f} Мбит/с "
        )
        frame = self._render_debug_context(frame)

        # No auto-wrap: each explicit newline advances exactly one row.
        print(f"{self._clear_frame()}\x1b[?7l{frame}\x1b[?7h", end="", flush=True)
        self._frame_line_breaks = frame.count("\n")
        self._arrow_frame += 1

    def finish(self) -> None:
        print(self._render_debug_context())
        print(f"\n\n{GREEN}🎉🎉🎉{RESET}")

    def report_error(self, error: Exception) -> None:
        print(f"\n\nОшибка: {error}", file=sys.stderr)

    def render_title(self) -> None:
        print("\n🚀 YANDEX INTERNETOMETER 🚀\n")

    def render_line(self, line: str) -> None:
        print(line)

    def render_download_totals(self, bits_per_second: float) -> None:
        print(f"{self._clear_frame()}⬅️ Входящая: {bits_per_second / MB:0.2f} Мбит/с")
        self._frame_line_breaks = 0

    def render_upload_totals(self, bits_per_second: float) -> None:
        print(f"{self._clear_frame()}➡️ Исходящая: {bits_per_second / MB:0.2f} Мбит/с")
        self._frame_line_breaks = 0

    def _clear_frame(self) -> str:
        up = f"\x1b[{self._frame_line_breaks}A" if self._frame_line_breaks else ""
        # Erase from column two to avoid archiving the frame in tmux scrollback.
        return f"\r{up}\x1b[C\x1b[J\r"

    def _generate_progress_bar(self, percentage: float) -> str:
        filled_bars_length = int(percentage * self._PROGRESS_BAR_LENGTH / 100)
        empty_bars_length = self._PROGRESS_BAR_LENGTH - filled_bars_length

        if self._is_download:
            result = f"[{self._EMPTY_BAR * empty_bars_length}{self._FILLED_BAR * filled_bars_length}]"
        else:
            result = f"[{self._FILLED_BAR * filled_bars_length}{self._EMPTY_BAR * empty_bars_length}]"

        return result

    def _render_debug_context(self, frame: str = "") -> str:
        if self._is_debug and self._debug_context:
            frame += "\n\n🛠️ ОТЛАДОЧНАЯ ИНФОРМАЦИЯ: 🛠️\n"
            for key, value in self._debug_context.items():
                frame += f"\n{key}: {value}"

        return frame
