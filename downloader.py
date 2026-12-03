import time
from interfaces import UI
from consts import CHUNK_SIZE, CONNECTION_TIMEOUT

from urllib.parse import urlsplit
from http.client import HTTPSConnection

from formulas import calculate_bits_per_second

from concurrent.futures import ThreadPoolExecutor
from threading import Lock, Event

from typing import NamedTuple

class CounterSnapshot(NamedTuple):
  now: float
  bytes_read: int
  progress: int

class FinalFrame(NamedTuple):
  bytes_read: int
  speed: float

class ProgressCounter:
  def __init__(self) -> None:
    self._lock = Lock()
    self._total_bytes_count = 0
    self._started_at: float | None = None
    self._duration = 10

  def increment_bytes(self, bytes_count: int) -> None:
    with self._lock:
      if self._started_at is None:
        self._started_at = time.perf_counter()

      self._total_bytes_count += bytes_count

  def snapshot(self) -> CounterSnapshot:
    with self._lock:
      now = time.perf_counter()
      bytes_read = self._total_bytes_count
      started_at = self._started_at

    progress = 0 if started_at is None else min(100, int((now - started_at) / self._duration * 100))
    return CounterSnapshot(now=now, bytes_read=bytes_read, progress=progress)

class Downloader:
  """Download manager"""

  # TODO: use requests lib?
  def __init__(self, url: str, counter: ProgressCounter, ui: UI):
    self._parsed_url = urlsplit(url)
    self._counter    = counter
    self._ui         = ui

  @classmethod
  def run(cls, url: str, ui: UI) -> None:
    counter = ProgressCounter()
    downloader = cls(url, counter, ui)

    stop = Event()
    final_frame: FinalFrame | None = None

    # TODO: how to calculate capacity?
    with ThreadPoolExecutor(max_workers=100) as pool:
      try:
        workers = [pool.submit(downloader.download, stop)]

        UI_UPDATE_INTERVAL_S = 0.1
        SPEED_EVAL_INTERVAL_S = 1.2
        start_at = time.perf_counter()
        next_ui_at, next_sample_at = start_at + UI_UPDATE_INTERVAL_S, start_at + SPEED_EVAL_INTERVAL_S
        prev_bytes_read = 0
        prev_measure_at = start_at
        prev_instant_speed = 0.0

        while workers:
          for worker in tuple(workers):
            if worker.done():
              worker.result()
              workers.remove(worker)

          if not workers:
            break

          next_update_at = min(next_ui_at, next_sample_at)
          time.sleep(max(0.0, next_update_at - time.perf_counter()))
          snap = counter.snapshot()
          now, bytes_read, progress = snap.now, snap.bytes_read, snap.progress

          if progress == 100:
            final_frame = FinalFrame(bytes_read=bytes_read, speed=calculate_bits_per_second(bytes_read, now - start_at))
            stop.set()
            break

          if now >= next_ui_at:
            avg_speed = calculate_bits_per_second(bytes_read, now - start_at)
            ui.report_progress(progress, bytes_read, avg_speed, sum(worker.running() for worker in workers))
            next_ui_at = now + UI_UPDATE_INTERVAL_S

          if now >= next_sample_at:
            instant_speed = calculate_bits_per_second(bytes_read - prev_bytes_read, now - prev_measure_at)

            # TODO: use some margin instead of strict gt?
            if instant_speed > prev_instant_speed:
              workers.append(pool.submit(downloader.download, stop))

            prev_bytes_read, prev_measure_at, prev_instant_speed = bytes_read, now, instant_speed
            next_sample_at = now + SPEED_EVAL_INTERVAL_S

        for worker in workers:
          worker.result()

      finally:
        stop.set()

    if final_frame is not None:
      ui.report_progress(100, final_frame.bytes_read, final_frame.speed, 0, force=True)


  def download(self, stop: Event) -> None:
    if self._parsed_url.scheme not in ['http', 'https']:
      raise Exception("Ссылка должна быть HTTP или HTTPS")

    if self._parsed_url.hostname is None:
      raise ValueError("В ссылке должен быть указан хост")

    connection = HTTPSConnection(self._parsed_url.hostname, self._parsed_url.port, timeout=CONNECTION_TIMEOUT)

    self._ui.debug_message(f"Устанавливаем соединение с {self._parsed_url.hostname}")
    connection.connect()
    self._ui.debug_message(f"Соединение установлено")

    while not stop.is_set():
      connection.request("GET", self._parsed_url.path)
      response = connection.getresponse()

      if response.status != 200:
        raise Exception(f"HTTP {response.status} {response.reason}, ожидался 200 ОК")

      raw_length = response.getheader("Content-Length")

      if raw_length is None:
        raise Exception("Сервер не прислал Content-Length")

      content_length = int(raw_length)
      if content_length == 0:
        raise Exception("Сервер вернул пустое тело ответа")

      bytes_read = 0
      while not stop.is_set() and (chunk := response.read(CHUNK_SIZE)):
        bytes_read += len(chunk)
        self._counter.increment_bytes(len(chunk))

      # TODO: нужно ли нам обрабатывать этот случай? При обрыве соединения ожидаю исключение от самой библиотеки?
      if bytes_read == 0 and not stop.is_set():
        raise Exception("Пустое тело ответа")
