"""Loads the native extension, explaining the failure on free-threaded builds it was not built for."""

from __future__ import annotations


def _load() -> None:
    try:
        import fanferro._core  # noqa: F401
    except (ImportError, SystemError) as error:  # SystemError: how CPython 3.14t refuses abi3 extensions
        import sys
        import sysconfig

        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            version = f"{sys.version_info.major}.{sys.version_info.minor}"
            raise ImportError(
                f"fanferro's native extension was not built for this interpreter (free-threaded python{version}t): "
                "each free-threaded version needs a build of its own. Install fanferro with that interpreter "
                f"(python{version}t -m pip install --force-reinstall fanferro; without a wheel for it, that builds "
                f"from source with a Rust toolchain, from Python 3.14 on), or use a standard build (python{version})"
            ) from error
        raise


_load()
