from formulas import calculate_bits_per_second
from consts import MEGA_BYTES

RED = "\x1b[31m"
RESET = "\x1b[0m"

def report_abort() -> None:
  print(f"\n\n{RED}Тест остановлен{RESET}")

def report_progress(bytes_read: int, duration_ms: int) -> None:
  speed = calculate_bits_per_second(bytes_read, duration_ms)

  print(f"\rПрочитано: {bytes_read / MEGA_BYTES:0.2f} МБ, Скорость: {speed / MEGA_BYTES:0.2f} Мбит/с", end="", flush=True)