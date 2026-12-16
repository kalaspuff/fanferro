"""Loads the native extension, explaining the failure on builds that cannot load it."""

from __future__ import annotations


def _load() -> None:
    try:
        import fanferro._core  # noqa: F401
    except (ImportError, SystemError) as error:  # SystemError: how CPython 3.14t refuses abi3 extensions
        import sysconfig

        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            raise ImportError(
                "fanferro does not support free-threaded CPython builds (such as python3.14t): its native "
                "extension uses the stable ABI (abi3), which they cannot load; use a standard build (python3.14)"
            ) from error
        raise


_load()
