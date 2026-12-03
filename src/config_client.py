from typing import TypedDict, Literal
from urllib.request import urlopen
from pydantic import TypeAdapter
from urllib.parse import urlsplit

class Probe(TypedDict):
  url: str
class ProbesConfig(TypedDict):
  probes: list[Probe]
class YandexConfig(TypedDict):
  download: ProbesConfig
  upload: ProbesConfig

class YandexConfigClient:
  """Configuration manager"""

  def __init__(self) -> None:
    self._config: YandexConfig | None = None
    self._config_adapter: TypeAdapter[YandexConfig] = TypeAdapter(YandexConfig)

  def _fetch_config(self) -> YandexConfig:
    try:
      url = "https://yandex.ru/internet/api/v0/get-probes"
      with urlopen(url, timeout=5) as response:
        return self._config_adapter.validate_json(response.read(), strict=True)
    except Exception:
      raise Exception("Не удалось загрузить конфигурацию")

  def _get_probe(self, section: Literal["download", "upload"]) -> Probe:
    if self._config is None:
      self._config = self._fetch_config()

    probes = [
      probe for probe in self._config[section]["probes"]
      if urlsplit(probe["url"]).path.endswith("/50mb")
    ]

    if not probes:
      probes = [
        probe for probe in self._config[section]["probes"]
        if "timeout" not in urlsplit(probe["url"]).query
      ]

    return probes[0]

  def download_probe(self) -> Probe:
    return self._get_probe("download")

  def upload_probe(self) -> Probe:
    return self._get_probe("upload")
    