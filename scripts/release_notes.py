"""Prints the CHANGELOG.md section of a version (the GitHub release notes). Fails if it is not fit for a release.

    python3 scripts/release_notes.py 0.2.0 > RELEASE_NOTES.md

A section has to be the first one below ``[Unreleased]``, with a date and at least one entry. The release workflow
checks that before it builds, and ``scripts/check_consistency.py`` on every change, for the version in Cargo.toml.

Standard library only: the release workflow runs it without installing anything.
"""

from __future__ import annotations

import datetime
import re
import sys
from pathlib import Path

CHANGELOG = Path(__file__).resolve().parents[1] / "CHANGELOG.md"


def section(changelog: str, version: str) -> str | None:
    """Returns the body of the ``## [version] - date`` section, or None if there is none."""
    match = re.search(rf"^## \[{re.escape(version)}\][^\n]*\n(.*?)(?=^## \[|\Z)", changelog, re.MULTILINE | re.DOTALL)
    return match.group(1).strip() if match else None


def problems(changelog: str, version: str) -> list[str]:
    """What keeps the section of ``version`` from being the notes of a release."""
    body = section(changelog, version)
    if body is None:
        return [f"CHANGELOG.md has no '## [{version}]' section"]
    found = []
    headings = re.findall(r"^## \[(.+?)\](.*)$", changelog, re.MULTILINE)
    released = [name for name, _ in headings if name != "Unreleased"]
    if released[0] != version or released.count(version) > 1:
        found.append(f"CHANGELOG.md must have one '## [{version}]' section, the first one below '## [Unreleased]'")
    date = dict(headings)[version].removeprefix(" - ")
    try:
        datetime.datetime.strptime(date, "%Y-%m-%d")
    except ValueError:
        found.append(f"CHANGELOG.md: '## [{version}]' needs the date of the release: '## [{version}] - YYYY-MM-DD'")
    if not any(line.strip() and not line.startswith("#") for line in body.splitlines()):
        found.append(f"CHANGELOG.md: the section '## [{version}]' says nothing")
    return found


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: release_notes.py VERSION", file=sys.stderr)
        return 2
    version = sys.argv[1].removeprefix("v")
    changelog = CHANGELOG.read_text(encoding="utf-8")
    if found := problems(changelog, version):
        print("\n".join(found), file=sys.stderr)
        return 1
    print(section(changelog, version))
    return 0


if __name__ == "__main__":
    sys.exit(main())
