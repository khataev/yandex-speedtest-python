import argparse
from urllib.parse import urlsplit
from http.client import HTTPConnection, HTTPSConnection
from typing import cast
import time
from config_client import YandexConfigClient
from consts import CHUNK_SIZE, CONNECTION_TIMEOUT, DOWNLOAD_ATTEMPTS

import formulas
from simple_ui import report_success, report_error
import tui_ui

class Downloader:
  """Download manager"""

  def __init__(self, url: str):
    # self._url = url
    self._parsed_url = urlsplit(url)

    if self._parsed_url.scheme not in ['http', 'https']:
      raise Exception("Ссылка должна быть HTTP или HTTPS")

    if self._parsed_url.hostname is None:
      raise ValueError("В ссылке должен быть указан хост")

    connection_class = HTTPSConnection if self._parsed_url.scheme == 'https' else HTTPConnection
    self._connection = connection_class(self._parsed_url.hostname, self._parsed_url.port, timeout=CONNECTION_TIMEOUT)

  def download(self) -> tuple[float, int]:
    start_ns = time.monotonic_ns()

    self._connection.request("GET", self._parsed_url.path)
    response = self._connection.getresponse()

    if response.status != 200:
      raise Exception(f"HTTP {response.status} {response.reason}, ожидался 200 ОК")

    bytes_read = 0
    chunk_number = 0
    while chunk := response.read(CHUNK_SIZE):
      chunk_number += 1
      bytes_read += len(chunk)
      tui_ui.report_progress(bytes_read, int((time.monotonic_ns() - start_ns) / 1_000_000))

    if bytes_read == 0:
      raise Exception("Пустое тело ответа")

    elapsed_ms = (time.monotonic_ns() - start_ns) / 1_000_000
    return elapsed_ms, bytes_read
    
class SpeedTest:
  """SpeedTest runner"""

  def _setup(self) -> None:
    self._config = YandexConfigClient()


  def run(self) -> None:
    self._setup()

    probe = self._config.download_probe()
    if not probe:
      raise Exception("Сервер для скачивания не найден")

    self._measure_speed(probe["url"])

  def _measure_speed(self, url: str) -> None:

    downloader = Downloader(url)
    total_elapsed_ms, total_bytes_read = downloader.download()

    report_success(
      total_bytes_read,
      total_elapsed_ms / DOWNLOAD_ATTEMPTS, 
      formulas.calculate_bits_per_second(total_bytes_read, total_elapsed_ms)
    )

def main() -> int:
  parser = argparse.ArgumentParser(
    description="""
  
  Измерение входящей скорости интернета

  Использование: python3 speedtest.py <url>
  Укажите прямой HTTP(S)-адрес файла. Утилита скачает его 10 раз подряд и выведет
  среднее время запроса, суммарный объём и скорость скачивания.

  --help  Показать справку
  """,
    formatter_class=argparse.RawDescriptionHelpFormatter
  )
  parser.add_argument("-d", "--debug", action="store_true", help="Режим отладки")

  args = parser.parse_args()

  try:
    SpeedTest().run()
    return 0
  except KeyboardInterrupt:
    tui_ui.report_abort()
    return 130
  except Exception as error:
    report_error(error)
    if args.debug:
      raise error
    return 1

raise SystemExit(main())
