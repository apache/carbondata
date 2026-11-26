"""AWR integration and CarbonData snapshots.

The package name is retained for existing AWR integration imports.
"""

__all__ = ["AWRMetadata", "AWRError", "CarbonDataStore"]


def __getattr__(name):
    if name in {"AWRMetadata", "AWRError"}:
        from . import awr
        return getattr(awr, name)
    if name == "CarbonDataStore":
        from .carbondata import CarbonDataStore
        return CarbonDataStore
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
