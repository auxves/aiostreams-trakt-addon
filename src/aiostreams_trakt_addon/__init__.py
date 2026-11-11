"""Entry point: `python -m aiostreams_trakt_addon`."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("aiostreams_trakt_addon")
except PackageNotFoundError:
    __version__ = "0.0.0"
