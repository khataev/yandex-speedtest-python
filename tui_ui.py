from formulas import calculate_bits_per_second
from consts import MEGA_BYTES
import time
import sys

RED = "\x1b[31m"
GREEN = "\x1b[32m"
RESET = "\x1b[0m"

class TuiUI:

  def __init__(self, refresh_interval_ms: int = 100) -> None:
    self._refresh_interval_ns = refresh_interval_ms * 1_000_000
    self.update_next_render_at()

  def report_abort(self) -> None:
    print(f"\n\n{RED}Тест остановлен{RESET}")

  def update_next_render_at(self) -> None:
    self._next_render_at = time.monotonic_ns() + self._refresh_interval_ns

  def report_progress(self, bytes_read: int, duration_ms: int) -> None:
    if self._next_render_at > time.monotonic_ns():
      return

    speed = calculate_bits_per_second(bytes_read, duration_ms)
    self.update_next_render_at()
    print(f"\rПрочитано: {bytes_read / MEGA_BYTES:0.2f} МБ, Скорость: {speed / MEGA_BYTES:0.2f} Мбит/с", end="", flush=True)

  def finish(self) -> None:
    print(f"\n\n{GREEN}КОНЕЦ{RESET}")

  def report_error(self, error: Exception) -> None:
    print(f"Ошибка: {error}", file=sys.stderr)