"""Takes the files of a version that PyPI has already, in place of newly built ones of the same names.

    python3 scripts/pypi_files.py 0.2.0 dist published --github-output "$GITHUB_OUTPUT"

PyPI never replaces a file, and a second run of the release workflow builds other files than the first one. So
that the GitHub release has the files that ``pip`` installs, whatever an earlier run uploaded: they are downloaded
to ``published``, checked against PyPI's SHA-256, and those of the same names are deleted from ``dist``. What is left
there is new to PyPI (``new=true``; ``new=false``: PyPI has everything, and nothing has to be uploaded).

Standard library only: the release workflow runs it without installing anything.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

INDEX = "https://pypi.org/pypi/fanferro/{version}/json"


def fetch(url: str, *, tries: int = 5, pause: float = 5.0) -> bytes | None:
    """What ``url`` answers, or None for a 404: other failures are tried again, and raised at last."""
    for left in reversed(range(tries)):
        try:
            with urllib.request.urlopen(url, timeout=60) as answer:
                return bytes(answer.read())
        except (OSError, http.client.HTTPException) as error:
            if isinstance(error, urllib.error.HTTPError):
                error.close()
                if error.code == 404:
                    return None
            if not left:
                raise
        time.sleep(pause)
    raise AssertionError("unreachable")


def take_published(version: str, built: Path, published: Path) -> list[str]:
    """Downloads what PyPI has of ``version`` to ``published``; returns the names of the files that are new to it."""
    answer = fetch(INDEX.format(version=version))
    for file in json.loads(answer)["urls"] if answer is not None else []:
        name = file["filename"]
        if Path(name).name != name:
            raise SystemExit(f"PyPI names a file {name!r}")
        content = fetch(file["url"])
        if content is None or hashlib.sha256(content).hexdigest() != file["digests"]["sha256"]:
            raise SystemExit(f"{name} could not be downloaded from PyPI as its index describes it")
        published.mkdir(parents=True, exist_ok=True)
        (published / name).write_bytes(content)
        (built / name).unlink(missing_ok=True)
        print(f"on PyPI already: {name}")
    return sorted(path.name for path in built.iterdir())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("version")
    parser.add_argument("built", type=Path)
    parser.add_argument("published", type=Path)
    parser.add_argument("--github-output", type=Path, help="append new=true or new=false for GitHub Actions")
    args = parser.parse_args()
    new = take_published(args.version, args.built, args.published)
    for name in new:
        print(f"new to PyPI: {name}")
    if args.github_output:
        with args.github_output.open("a", encoding="utf-8") as output:
            output.write(f"new={'true' if new else 'false'}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
