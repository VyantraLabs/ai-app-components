"""aiplane: portable AI platform components."""
from importlib import metadata as _md


def get_version() -> str:
    try:
        return _md.version("aiplane")
    except _md.PackageNotFoundError:  # source tree that was never installed
        return "0+unknown"


__version__ = get_version()
