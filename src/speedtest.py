import argparse

from config_client import YandexConfigClient
from interfaces import UI
from measurement import MeasureDownload, MeasureUpload
from tui_ui import TuiUI


class SpeedTest:
    """SpeedTest runner"""

    def __init__(self, ui: UI):
        self._ui = ui

    def run(self, test_download: bool = True, test_upload: bool = True) -> None:
        config = YandexConfigClient().get_config()
        self._ui.render_title()
        if test_download:
            MeasureDownload.run(config, self._ui)
        if test_upload:
            print()
            MeasureUpload.run(config, self._ui)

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
    parser.add_argument(
        "-do",
        "--download-only",
        action="store_true",
        help="Только оценка входящей скорости",
    )
    parser.add_argument(
        "-uo",
        "--upload-only",
        action="store_true",
        help="Только оценка исходящей скорости",
    )

    args = parser.parse_args()

    ui = TuiUI(is_debug=args.debug)
    try:
        if args.download_only and args.upload_only:
            raise ValueError("Несовместимые режимы --download-only и --upload-only")

        SpeedTest(ui).run(
            test_download=not args.upload_only, test_upload=not args.download_only
        )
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
