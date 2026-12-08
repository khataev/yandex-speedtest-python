from http.client import HTTPException
from typing import NotRequired, TypedDict
from urllib.request import urlopen

from pydantic import TypeAdapter, ValidationError


class DownloadProbe(TypedDict):
    url: str
    timeout: NotRequired[int]


class UploadProbe(TypedDict):
    url: str
    postUrl: str
    statsUrl: str
    timeout: NotRequired[int]


class ProbesConfig[ProbeType](TypedDict):
    probes: list[ProbeType]


class YandexConfig(TypedDict):
    download: ProbesConfig[DownloadProbe]
    upload: ProbesConfig[UploadProbe]


class ConfigLoadError(RuntimeError):
    pass


class YandexConfigClient:
    """Configuration manager"""

    def __init__(self) -> None:
        self._config: YandexConfig | None = None
        self._config_adapter: TypeAdapter[YandexConfig] = TypeAdapter(YandexConfig)

    def _fetch_config(self) -> YandexConfig:
        try:
            url = "https://yandex.ru/internet/api/v0/get-probes"
            with urlopen(url, timeout=5) as response:
                data = response.read()
        except (OSError, HTTPException) as exc:
            raise ConfigLoadError("Не удалось загрузить конфигурацию") from exc

        try:
            return self._config_adapter.validate_json(data, strict=True)
        except ValidationError as exc:
            raise ConfigLoadError("Сервер вернул некорректную конфигурацию") from exc

    def get_config(self) -> YandexConfig:
        if self._config is None:
            self._config = self._fetch_config()
        return self._config
