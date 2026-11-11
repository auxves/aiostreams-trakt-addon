import sys

from . import __version__
from .config import Config
from .server import run


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if "--version" in args or "-V" in args:
        print(__version__)
        return 0
    run(Config.from_env())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
