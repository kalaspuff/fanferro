"""The repository scripts (consistency checks, release helper, wheel smoke test, benchmark) keep working."""

from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import shutil
import subprocess
import sys
import tomllib
import urllib.error
import urllib.request
from collections.abc import Callable
from email.message import Message
from pathlib import Path
from types import ModuleType

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"scripts_{name}", SCRIPTS / f"{name}.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look up their module there (Python 3.12)
    spec.loader.exec_module(module)
    return module


def test_code_and_docs_are_consistent(capsys: pytest.CaptureFixture[str]) -> None:
    check_consistency = load("check_consistency")
    assert check_consistency.main() == 0, capsys.readouterr().out


@pytest.mark.parametrize(
    ("edit", "problem"),
    [
        (
            lambda init: init.replace("from fanferro import errors as errors\n", ""),
            "must import `from fanferro import errors as errors`",
        ),
        (
            lambda init: init + "\n\ndef __getattr__(name: str) -> object:\n    raise AttributeError(name)\n",
            "must define __getattr__ under `if not TYPE_CHECKING:`",
        ),
    ],
)
def test_submodules_the_type_checkers_cannot_see_fail_the_checks(
    monkeypatch: pytest.MonkeyPatch, edit: Callable[[str], str], problem: str
) -> None:
    check_consistency = load("check_consistency")
    read = check_consistency.read
    init = edit(read("python/fanferro/__init__.py"))
    assert init != read("python/fanferro/__init__.py")
    monkeypatch.setattr(check_consistency, "read", lambda path: init if path.endswith("__init__.py") else read(path))
    assert [problem in found for found in check_consistency.submodules_typed()] == [True]


@pytest.mark.parametrize(
    ("old", "new", "problems"),
    [
        (
            "]' || '[]'",
            """, {"os": "ubuntu-latest", "python": "3.12"}, {"os": "windows-latest", "python": "3.12"}]' || '[]'""",
            ["must test Python 3.12", "must test on windows-latest"],
        ),
        (
            '{"os": "macos-latest", "python": "3.12"}',
            '{"os": "macos-latest", "python": "3.12"}, {"os": "macos-latest", "python": "3.15"}',
            ["must test on macos-latest", "must expect 14 pytest jobs, and 6 on a pull request"],
        ),
        (
            '{"os": "windows-latest", "python": "3.15"}',
            '{"os": "windows-latest", "python": "3.16"}',
            ["excludes Python 3.16 on windows-latest", "must expect 14 pytest jobs, and 8 on a pull request"],
        ),
        (
            'python: ["3.12", "3.13", "3.14", "3.15"]',
            'python: ["3.12", "3.13", "3.14", "3.15", "3.16"]',
            ["must expect 16 pytest jobs, and 9 on a pull request"],
        ),
        ('- python: "3.14t"', '- python: "3.16"', ["must test a Python without the GIL"]),
        ("REDUCED: ${{ github.event_name == 'pull_request' && ", "REDUCED: ${{ ", ["must have the same condition"]),
    ],
)
def test_pull_requests_run_enough_of_the_pytest_jobs(
    monkeypatch: pytest.MonkeyPatch, old: str, new: str, problems: list[str]
) -> None:
    check_consistency = load("check_consistency")
    text = check_consistency.read(".github/workflows/ci.yml")
    assert old in text
    monkeypatch.setattr(check_consistency, "read", lambda path: text.replace(old, new))
    found = list(check_consistency.pull_requests_test_enough())
    assert all(any(problem in line for line in found) for problem in problems), found


@pytest.mark.parametrize(
    ("current", "requested", "expected"),
    [
        ("0.1.0", "patch", "0.1.1"),
        ("0.1.3", "minor", "0.2.0"),
        ("0.4.2", "major", "0.5.0"),
        ("1.4.2", "major", "2.0.0"),
        ("1.4.2", "minor", "1.5.0"),
        ("0.1.0", "0.3.0", "0.3.0"),
    ],
)
def test_release_version_bumps(current: str, requested: str, expected: str) -> None:
    assert load("release").next_version(current, requested) == expected


def test_release_rejects_invalid_versions() -> None:
    with pytest.raises(SystemExit, match="invalid version"):
        load("release").next_version("0.1.0", "v0.2")


def test_benchmark_runs() -> None:
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPTS / "benchmark.py"), "-n", "30", "--json"],
        capture_output=True,
        encoding="utf-8",
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    # Each scenario with the default telemetry and with Telemetry.disabled().
    assert [(row["scenario"], row["telemetry"]) for row in rows] == [
        (scenario, telemetry) for scenario in load("benchmark").SCENARIOS for telemetry in ("default", "disabled")
    ]
    assert all(row["messages"] == 30 and row["wall_us_per_message"] > 0 for row in rows)


def test_benchmark_runs_with_sns_notifications() -> None:
    scenarios = "publish,publish-batch-10,consume"
    command = ["-n", "12", "--sns", "--scenarios", scenarios, "--telemetry", "disabled", "--json"]
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPTS / "benchmark.py"), *command],
        capture_output=True,
        encoding="utf-8",
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    assert [row["scenario"] for row in rows] == scenarios.split(",")
    assert all(row["peak_rss_mib"] is None if sys.platform == "win32" else row["peak_rss_mib"] > 0 for row in rows)


def test_benchmark_runs_with_large_offloaded_bodies() -> None:
    scenarios = "publish,publish-batch-10,consume"
    command = ["-n", "12", "--body-size", "300000", "--offload", "--scenarios", scenarios, "--json"]
    command += ["--telemetry", "disabled"]
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPTS / "benchmark.py"), *command],
        capture_output=True,
        encoding="utf-8",
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    assert [row["scenario"] for row in rows] == scenarios.split(",")


def test_benchmark_runs_one_telemetry_configuration() -> None:
    command = [sys.executable, "-I", str(SCRIPTS / "benchmark.py"), "-n", "30", "--json"]
    command += ["--scenarios", "publish", "--telemetry", "disabled"]
    result = subprocess.run(command, capture_output=True, encoding="utf-8", timeout=120, check=False)
    assert result.returncode == 0, result.stderr
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    assert [(row["scenario"], row["telemetry"]) for row in rows] == [("publish", "disabled")]


def test_performance_page_takes_the_medians_of_a_run() -> None:
    performance_page = load("performance_page")
    runs = [{"cpu": cpu, "rate": rate} for cpu, rate in ((61.4, 13431), (9000.0, 1), (59.4, 99999))]
    numbers = performance_page.render({series.name: runs for series in performance_page.SERIES}, "fanferro 1.2.3")
    assert numbers.startswith("fanferro 1.2.3\n")
    assert "one after another | 61 µs | 61 µs | 13,000 |" in numbers
    assert "without raw message delivery | 61 µs | - | 13,000 |" in numbers  # memory broker only
    page = performance_page.PAGE.read_text(encoding="utf-8")
    written = performance_page.replace_numbers(page, numbers)
    assert numbers in written
    assert performance_page.replace_numbers(written, numbers) == written
    before, after = page.split(performance_page.BEGIN)[0], page.split(performance_page.END)[1]
    assert written.startswith(before)
    assert written.endswith(after)


def test_performance_page_measures_scenarios_the_benchmark_has() -> None:
    performance_page, benchmark = load("performance_page"), load("benchmark")
    for series in performance_page.SERIES:
        arguments = series.arguments.split()
        assert arguments[arguments.index("--scenarios") + 1] in benchmark.SCENARIOS


def test_wheel_smoke_test_passes() -> None:
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPTS / "smoke_test.py")],
        capture_output=True,
        encoding="utf-8",
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert " OK on " in result.stdout


@pytest.mark.parametrize(
    ("expression", "accepted"),
    [
        ("MIT", True),
        ("MIT/Apache-2.0", True),
        ("GPL-3.0-only OR MIT", True),
        ("GPL-3.0-only AND MIT", False),
        ("ISC AND (MPL-2.0 OR Apache-2.0)", True),
        ("(MIT OR ISC) AND MPL-2.0", False),
        ("Apache-2.0 WITH LLVM-exception", False),
        ("unknown", False),
        ("MIT AND", False),
        ("", False),
    ],
)
def test_licences_of_crates_are_accepted_by_expression(expression: str, accepted: bool) -> None:
    assert load("third_party_licenses").is_accepted(expression) is accepted


def test_licence_texts_of_crates_are_collected_once(tmp_path: Path) -> None:
    licenses = load("third_party_licenses")
    files = {
        "one/LICENSE-MIT": "Copyright A\n",
        "one/NOTICE": "Notice of one\n",
        "one/src/vendored/LICENSE": "Copyright B\n",
        "one/tests/data/LICENSE": "Copyright of a test file\n",
        "two/LICENSE": "Copyright   A",
    }
    for name, text in files.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text, encoding="utf-8")
    page = licenses.render([licenses.Crate(name, "MIT", tmp_path / name) for name in ("one", "two")])
    assert "\none (MIT)\ntwo (MIT)\n" in page
    assert page.count("Copyright A\n") == 1
    assert "\none, two\n" in page
    assert "Notice of one" in page
    assert "Copyright B" in page
    assert "test file" not in page


def test_crates_without_an_accepted_licence_or_a_text_are_all_reported(tmp_path: Path) -> None:
    licenses = load("third_party_licenses")
    crates = [licenses.Crate("copyleft", "GPL-3.0-only", tmp_path), licenses.Crate("bare", "MIT", tmp_path)]
    with pytest.raises(licenses.LicenceError, match=r"(?s)copyleft: .*ACCEPTED.*\nbare: .*scripts/licenses/bare"):
        licenses.render(crates)


def test_licence_texts_cover_the_targets_of_a_release() -> None:
    licenses = load("third_party_licenses")
    assert licenses.release_targets() == [
        f"{machine}-{system}"
        for machine in ("aarch64", "x86_64")
        for system in ("apple-darwin", "pc-windows-msvc", "unknown-linux-gnu", "unknown-linux-musl")
    ]


def test_backend_probe_runs_and_compares(tmp_path: Path) -> None:
    probe = str(SCRIPTS / "probe_backends.py")
    scenarios = ["provision.queue_defaults", "provision.missing_resources", "sqs.roundtrip"]
    only = [argument for name in scenarios for argument in ("--only", f"^{name}$")]
    outputs = [tmp_path / "first.json", tmp_path / "second.json"]
    for output in outputs:
        command = [sys.executable, "-I", probe, "run", "--target", "memory", "--out", str(output), *only]
        result = subprocess.run(command, capture_output=True, encoding="utf-8", timeout=120, check=False)
        assert result.returncode == 0, result.stdout + result.stderr
    record = json.loads(outputs[0].read_text(encoding="utf-8"))
    assert sorted(record["scenarios"]) == sorted(scenarios)
    assert {result["status"] for result in record["scenarios"].values()} == {"ok"}
    text = outputs[0].read_text(encoding="utf-8")
    assert "000000000000" not in text, "account ids are normalised"
    assert "ffprobe-" not in text, "resource names are normalised"
    compared = subprocess.run(
        [sys.executable, "-I", probe, "compare", *map(str, outputs)],
        capture_output=True,
        encoding="utf-8",
        timeout=60,
        check=False,
    )
    assert compared.returncode == 0, compared.stderr
    assert compared.stdout.rstrip().endswith("differences from memory#0: memory#1 0"), compared.stdout
    policy = load("probe_backends").iam_policy("123456789012")
    assert all("123456789012" in json.dumps(s) for s in policy["Statement"][:2])


@pytest.mark.skipif(sys.platform == "win32" or shutil.which("bash") is None, reason="needs bash")
def test_aws_cli_probe_is_valid_shell() -> None:
    script = str(SCRIPTS / "probe_aws_cli.sh")
    result = subprocess.run(["bash", "-n", script], capture_output=True, encoding="utf-8", timeout=30, check=False)
    assert result.returncode == 0, result.stderr
    if shutil.which("shellcheck"):
        result = subprocess.run(["shellcheck", script], capture_output=True, encoding="utf-8", timeout=60, check=False)
        assert result.returncode == 0, result.stdout


CHANGELOG = """# Changelog

Intro.

## [Unreleased]

{unreleased}
## [0.2.0] - Unreleased

First release.

## [0.1.0] - 2026-01-01

Old.
"""


@pytest.mark.parametrize("unreleased", ["", "Hand-written note.\n"])
def test_release_dates_a_hand_written_section(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unreleased: str) -> None:
    release = load("release")
    changelog = tmp_path / "CHANGELOG.md"
    monkeypatch.setattr(release, "CHANGELOG", changelog)
    changelog.write_text(CHANGELOG.format(unreleased=unreleased), encoding="utf-8")
    release.update_changelog("0.2.0", generated="unused")
    text = changelog.read_text(encoding="utf-8")
    assert "## [0.2.0] - Unreleased" not in text
    assert "## [Unreleased]\n\n## [0.2.0] - 2" in text
    notes = load("release_notes").section(text, "0.2.0")
    assert notes == ("Hand-written note.\n\nFirst release." if unreleased else "First release.")


@pytest.mark.parametrize("unreleased", ["", "Hand-written note.\n"])
def test_release_inserts_the_generated_section(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unreleased: str
) -> None:
    release = load("release")
    changelog = tmp_path / "CHANGELOG.md"
    monkeypatch.setattr(release, "CHANGELOG", changelog)
    changelog.write_text(CHANGELOG.format(unreleased=unreleased).replace("0.2.0", "0.1.1"), encoding="utf-8")
    release.update_changelog("0.3.0", generated="## [0.3.0] - 2026-10-11\n\n### Features\n\n- Thing")
    text = changelog.read_text(encoding="utf-8")
    assert text.index("## [Unreleased]") < text.index("## [0.3.0] - 2026-10-11") < text.index("## [0.1.1]")
    notes = load("release_notes").section(text, "0.3.0")
    expected = "### Features\n\n- Thing"
    assert notes == (f"Hand-written note.\n\n{expected}" if unreleased else expected)
    assert load("release_notes").section(text, "Unreleased") == ""
    with pytest.raises(SystemExit, match="already has a section"):
        release.update_changelog("0.3.0", generated="")


def test_release_merges_hand_written_entries_with_generated_ones(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Hand-written entries mention their pull requests: git-cliff lists those again, and a group of
    # both (two "Bug fixes" headings) would read badly in the release notes.
    release = load("release")
    changelog = tmp_path / "CHANGELOG.md"
    monkeypatch.setattr(release, "CHANGELOG", changelog)
    unreleased = (
        "### Behaviour changes\n\n- Changed.\n\n### Bug fixes\n\n"
        "- **consumer:** Fixed, as described by hand (#8)\n- Also fixed by hand (#9)\n"
    )
    changelog.write_text(CHANGELOG.format(unreleased=unreleased).replace("0.2.0", "0.1.1"), encoding="utf-8")
    generated = (
        "## [0.3.0] - 2026-10-11\n\n### Features\n\n- Thing (#7)\n\n### Bug fixes\n\n"
        "- **consumer:** Fixed (#8)\n- Also fixed (#9)\n- Another fix (#10) (#10)\n\n"
        "### Documentation\n\n- Docs for the fix (#9)"
    )
    release.update_changelog("0.3.0", generated=generated)
    notes = load("release_notes").section(changelog.read_text(encoding="utf-8"), "0.3.0")
    assert notes == (
        "### Behaviour changes\n\n- Changed.\n\n### Bug fixes\n\n"
        "- **consumer:** Fixed, as described by hand (#8)\n- Also fixed by hand (#9)\n- Another fix (#10) (#10)\n\n"
        "### Features\n\n- Thing (#7)"
    )


def test_release_gives_git_cliff_a_github_token(monkeypatch: pytest.MonkeyPatch) -> None:
    # Unauthenticated, git-cliff's GitHub API requests share runners' rate limit of 60 an hour
    # and git-cliff panics once it runs out (exit status 101 in the Prepare release workflow).
    release = load("release")
    calls: list[tuple[list[str], dict[str, str] | None]] = []

    def run(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        env = kwargs.get("env")
        calls.append((args, env if isinstance(env, dict) else None))
        if args[:2] == ["gh", "auth"]:
            return subprocess.CompletedProcess(args, 0, stdout="gh-token\n", stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="## [0.3.0]\n", stderr="")

    monkeypatch.setattr(release.subprocess, "run", run)
    monkeypatch.setenv("GITHUB_TOKEN", "workflow-token")
    assert release.generated_section("0.3.0") == "## [0.3.0]"
    assert [args[0] for args, _ in calls] == ["uvx"]
    assert calls[-1][1] is not None
    assert calls[-1][1]["GITHUB_TOKEN"] == "workflow-token"

    calls.clear()
    monkeypatch.delenv("GITHUB_TOKEN")
    release.generated_section("0.3.0")
    assert [args[0] for args, _ in calls] == ["gh", "uvx"]
    assert calls[-1][1] is not None
    assert calls[-1][1]["GITHUB_TOKEN"] == "gh-token"


def test_release_reports_why_git_cliff_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    release = load("release")

    def run(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        if args[:2] == ["gh", "auth"]:
            return subprocess.CompletedProcess(args, 1, stdout="", stderr="not logged in")
        return subprocess.CompletedProcess(args, 101, stdout="", stderr="panicked: Could not get github metadata")

    monkeypatch.setattr(release.subprocess, "run", run)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    with pytest.raises(SystemExit, match=r"(?s)exit status 101 \(set GITHUB_TOKEN.*Could not get github metadata"):
        release.generated_section("0.3.0")


def _cliff_commit(message: str, group: str, pr_number: int | None) -> dict[str, object]:
    remote = {
        "username": None,
        "pr_author": None,
        "pr_title": None,
        "pr_number": pr_number,
        "pr_numbers": [pr_number] if pr_number else [],
        "pr_labels": [],
        "is_first_time": False,
    }
    no_remote = {**remote, "pr_number": None, "pr_numbers": []}
    person = {"name": "a", "email": "a@example.com", "timestamp": 0}
    return {
        "id": message,
        "message": message,
        "group": group,
        "scope": None,
        "breaking": False,
        "links": [],
        "conventional": True,
        "merge_commit": False,
        "author": person,
        "committer": person,
        "remote": remote,
        "github": remote,
        **dict.fromkeys(("gitlab", "gitea", "bitbucket", "azure_devops"), no_remote),
    }


@pytest.mark.skipif(shutil.which("uvx") is None, reason="needs uvx to run git-cliff")
def test_changelog_template_lists_each_pull_request_once(tmp_path: Path) -> None:
    # With a GitHub token (as in the "Prepare release" workflow) git-cliff knows each commit's pull
    # request, and the subjects of squash merges end with its number already.
    context = [
        {
            "version": "v0.3.0",
            "timestamp": 0,
            "commits": [
                _cliff_commit("fix the thing (#5)", "<!-- 1 -->Bug fixes", 5),
                _cliff_commit("add the other thing", "<!-- 0 -->Features", 7),
                _cliff_commit("pushed directly", "<!-- 0 -->Features", None),
            ],
            "submodule_commits": {},
            **{key: {"contributors": []} for key in ("github", "gitlab", "gitea", "bitbucket", "azure_devops")},
        }
    ]
    path = tmp_path / "context.json"
    path.write_text(json.dumps(context), encoding="utf-8")
    result = subprocess.run(
        ["uvx", load("release").GIT_CLIFF, "--config", "cliff.toml", "--from-context", str(path), "--strip", "all"],
        cwd=SCRIPTS.parent,
        check=True,
        capture_output=True,
        encoding="utf-8",
    )
    assert result.stdout.strip().partition("\n")[2].strip() == (
        "### Features\n\n- Add the other thing (#7)\n- Pushed directly\n\n### Bug fixes\n\n- Fix the thing (#5)"
    )


def test_release_notes_of_the_current_version_exist(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    cargo = tomllib.loads((SCRIPTS.parent / "Cargo.toml").read_text(encoding="utf-8"))
    monkeypatch.setattr(sys, "argv", ["release_notes.py", "v" + cargo["workspace"]["package"]["version"]])
    assert load("release_notes").main() == 0, capsys.readouterr().err
    assert capsys.readouterr().out.strip()


@pytest.mark.parametrize(
    ("changelog", "problem"),
    [
        ("## [0.2.0] - 2026-12-24\n\n### Added\n\n- A thing.\n", None),
        ("", "has no '## [0.2.0]' section"),
        ("## [0.2.0]\n\n- A thing.\n", "needs the date"),
        ("## [0.2.0] - Unreleased\n\n- A thing.\n", "needs the date"),
        ("## [0.2.0] - 2026-02-30\n\n- A thing.\n", "needs the date"),
        ("## [0.2.0] - 2026-12-24\n\n", "says nothing"),
        ("## [0.2.0] - 2026-12-24\n\n### Added\n\n", "says nothing"),
        ("## [0.3.0] - 2026-12-25\n\n- A.\n\n## [0.2.0] - 2026-12-24\n\n- B.\n", "the first one below"),
        ("## [0.2.0] - 2026-12-24\n\n- A.\n\n## [0.2.0] - 2026-12-24\n\n- B.\n", "must have one"),
    ],
)
def test_a_section_unfit_for_a_release_is_refused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    changelog: str,
    problem: str | None,
) -> None:
    release_notes = load("release_notes")
    text = "# Changelog\n\n## [Unreleased]\n\n" + changelog + "\n## [0.1.0] - 2026-10-12\n\n- First.\n"
    monkeypatch.setattr(release_notes, "CHANGELOG", tmp_path / "CHANGELOG.md")
    (tmp_path / "CHANGELOG.md").write_text(text, encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["release_notes.py", "0.2.0"])
    assert release_notes.main() == (1 if problem else 0)
    output = capsys.readouterr()
    assert (problem or "") in output.err
    assert output.out == ("" if problem else "### Added\n\n- A thing.\n")


@pytest.mark.parametrize("on_pypi", [[], ["a.whl"], ["a.whl", "b.whl", "arm.whl"]])
def test_files_that_pypi_has_take_the_place_of_new_ones(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, on_pypi: list[str]
) -> None:
    pypi_files = load("pypi_files")
    pypi, built, published = (tmp_path / name for name in ("pypi", "dist", "published"))
    pypi.mkdir()
    built.mkdir()
    for name in ("a.whl", "b.whl"):
        (built / name).write_bytes(b"new " + name.encode())
    urls = []
    for name in on_pypi:
        content = b"old " + name.encode()
        (pypi / name).write_bytes(content)
        digests = {"sha256": hashlib.sha256(content).hexdigest()}
        urls.append({"filename": name, "url": (pypi / name).as_uri(), "digests": digests})
    (pypi / "0.2.0.json").write_text(json.dumps({"urls": urls}), encoding="utf-8")
    monkeypatch.setattr(pypi_files, "INDEX", pypi.as_uri() + "/{version}.json")
    output = tmp_path / "output"
    monkeypatch.setattr(
        sys, "argv", ["pypi_files.py", "0.2.0", str(built), str(published), "--github-output", str(output)]
    )
    assert pypi_files.main() == 0
    new = sorted({"a.whl", "b.whl"} - set(on_pypi))
    assert sorted(path.name for path in built.iterdir()) == new
    assert {path.name: path.read_bytes() for path in published.glob("*")} == {
        name: b"old " + name.encode() for name in on_pypi
    }
    assert output.read_text(encoding="utf-8") == f"new={'true' if new else 'false'}\n"


def test_a_version_that_pypi_does_not_know_is_new_and_other_failures_are_not_taken_for_that(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pypi_files = load("pypi_files")
    (tmp_path / "a.whl").write_bytes(b"new")
    codes = iter([503, 404, 503, 503, 503, 503, 503])

    def urlopen(url: str, timeout: float) -> None:
        raise urllib.error.HTTPError(url, next(codes), "refused", Message(), io.BytesIO())

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(pypi_files.time, "sleep", lambda seconds: None)
    assert pypi_files.take_published("0.2.0", tmp_path, tmp_path / "published") == ["a.whl"]
    with pytest.raises(urllib.error.HTTPError, match="503"):
        pypi_files.take_published("0.2.0", tmp_path, tmp_path / "published")


def test_a_file_that_is_not_what_pypi_describes_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pypi_files = load("pypi_files")
    built = tmp_path / "dist"
    built.mkdir()
    (built / "a.whl").write_bytes(b"new")
    (tmp_path / "a.whl").write_bytes(b"cut short")
    file = {"filename": "a.whl", "url": (tmp_path / "a.whl").as_uri(), "digests": {"sha256": "0" * 64}}
    (tmp_path / "0.2.0.json").write_text(json.dumps({"urls": [file]}), encoding="utf-8")
    monkeypatch.setattr(pypi_files, "INDEX", tmp_path.as_uri() + "/{version}.json")
    with pytest.raises(SystemExit, match="could not be downloaded"):
        pypi_files.take_published("0.2.0", built, tmp_path / "published")
    assert (built / "a.whl").read_bytes() == b"new"


def test_python_mutants_leave_annotations_strings_and_keyword_markers_alone(tmp_path: Path) -> None:
    mutate_python = load("mutate_python")
    module = tmp_path / "module.py"
    module.write_text(
        "from __future__ import annotations\n"
        "from typing import TYPE_CHECKING\n"
        "if TYPE_CHECKING:\n"
        "    X = 1 + 2\n"
        "type Pair[T] = tuple[T, T] | None\n"
        "def limit[T: int | str](value: int | None = None, *, cap: int = 3) -> int | None:\n"
        '    """not 1 < 2"""\n'
        "    if value is not None and value > cap:\n"
        '        return cap * 2 if "a" in "abc" else not cap\n'
        "    return value\n",
        encoding="utf-8",
    )
    found = mutate_python.mutants(module)
    assert [(mutant.line, mutant.old, mutant.new) for mutant in found] == [
        (6, "3", "4"),  # the default, not the annotations, type parameters or the `*`
        (8, "not", ""),
        (8, "and", "or"),
        (8, ">", ">="),
        (9, "*", "/"),
        (9, "2", "3"),
        (9, "in", "not in"),
        (9, "not", ""),
    ]
    assert "if value is None and" in found[1].source
    assert [mutant.id for mutant in mutate_python.mutants(module, [(9, 9)])] == [0, 1, 2, 3]


def test_the_probe_says_where_a_returned_policy_differs() -> None:
    compare = load("probe_backends").compare_documents
    first = {"Sid": "b", "Action": ["y", "x"], "Resource": "*"}
    second = {"Sid": "a", "Action": ["z"], "Resource": "*"}
    written = json.dumps({"Version": "1", "Statement": [first, second]})
    same = {"text": False, "keys": [], "lists": [], "single": [], "content": []}

    assert compare(written, written) == {**same, "text": True}
    assert compare(written, json.dumps(json.loads(written), indent=1)) == same
    statements = [{"Resource": "*", "Sid": "a", "Action": ["z"]}, first]
    returned = compare(written, json.dumps({"Version": "1", "Statement": statements}))
    assert returned == {**same, "keys": ["$.Statement[]"], "lists": ["$.Statement"]}
    statements = [{**first, "Action": ["x", "y"]}, {**second, "Action": "z"}]
    returned = compare(written, json.dumps({"Version": "1", "Statement": statements}))
    assert returned == {**same, "lists": ["$.Statement[].Action"], "single": ["$.Statement[].Action"]}
    returned = compare(written, json.dumps({"Version": "2", "Statement": [first]}))
    assert returned == {**same, "content": ["$.Statement", "$.Version"]}
    assert compare(written, "") == {**same, "content": ["$"]}
