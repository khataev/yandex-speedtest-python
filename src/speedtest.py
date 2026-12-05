import argparse

from config_client import YandexConfigClient
from downloader import Downloader, Uploader
from interfaces import UI
from tui_ui import TuiUI


class SpeedTest:
    """SpeedTest runner"""

    def __init__(self, ui: UI):
        self._ui = ui

    def run(self) -> None:
        config = YandexConfigClient().get_config()
        Downloader.run(config, self._ui)
        Uploader.run(config, self._ui)

        self._ui.finish()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="""
  
  Измерение входящей скорости интернета

  Использование: python3 speedtest.py <url>
  Укажите прямой HTTP(S)-адрес файла. Утилита скачает его 10 раз подряд и выведет
  среднее время запроса, суммарный объём и скорость скачивания.

  --help  Показать справку
  """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("-d", "--debug", action="store_true", help="Режим отладки")

    args = parser.parse_args()

    ui = TuiUI(is_debug=args.debug)
    try:
        SpeedTest(ui).run()
        return 0
    except KeyboardInterrupt:
        ui.report_abort()
        return 130
    except Exception as error:
        ui.report_error(error)
        if args.debug:
            raise
        return 1


raise SystemExit(main())
