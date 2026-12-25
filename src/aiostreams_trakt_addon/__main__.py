import sys

from . import __version__
from .config import Config, ConfigError
from .server import run


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if "--version" in args or "-V" in args:
        print(__version__)
        return 0
    try:
        config = Config.from_env()
    except ConfigError as err:
        raise SystemExit(str(err)) from None
    run(config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
