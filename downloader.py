import time
from interfaces import UI
from consts import CHUNK_SIZE, CONNECTION_TIMEOUT

from urllib.parse import urlsplit
from http.client import HTTPConnection, HTTPSConnection

class Downloader:
  """Download manager"""

  def __init__(self, url: str, ui: UI):
    # self._url = url
    self._parsed_url = urlsplit(url)
    self._ui = ui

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
      self._ui.report_progress(bytes_read, int((time.monotonic_ns() - start_ns) / 1_000_000))

    if bytes_read == 0:
      raise Exception("Пустое тело ответа")

    elapsed_ms = (time.monotonic_ns() - start_ns) / 1_000_000
    return elapsed_ms, bytes_read
   