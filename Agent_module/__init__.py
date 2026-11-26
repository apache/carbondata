"""Official AWR native core with CarbonData historical storage."""

__all__ = ["AWRRuntime", "AWRMetadata", "AWRError", "CarbonDataStore"]


def __getattr__(name):
    if name in {"AWRRuntime", "AWRError"}:
        from . import runtime
        return getattr(runtime, name)
    if name in {"AWRMetadata", "CarbonDataStore"}:
        from . import ai_carbon
        return getattr(ai_carbon, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
