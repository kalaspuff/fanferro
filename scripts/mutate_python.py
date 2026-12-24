"""Mutation testing of fanferro's Python modules: which small changes to a file no test notices.

mutmut 2 cannot read most of the package (its parser, parso, refuses PEP 695 syntax), so this
script makes the mutants itself: it swaps comparison, arithmetic and boolean operators, drops
``not``, turns ``in`` into ``not in`` and ``is`` into ``is not``, flips ``True``/``False`` and
``break``/``continue`` and adds one to numbers. It leaves annotations, type parameters, ``type``
aliases, ``if TYPE_CHECKING:`` blocks, ``@overload`` stubs and strings alone (annotations are lazy
under ``from __future__ import annotations``; strings are mostly wording), and keyword-only markers
(``*`` would become a positional-only ``/``).

Each mutant is tested in a copy of the repository of its own (``--workers`` of them run at once:
the tests mostly wait, so more workers than CPUs pay off), with the copy's ``python`` directory
first on ``PYTHONPATH`` and the built extension copied along with it. A mutant survives when the
tests pass, is killed when they fail, and timed out when they hang; a run ending otherwise (an
import error, no tests collected) is reported as an error. Results are appended to
``<out>/results.jsonl``, so an interrupted run resumes where it stopped.

Usage::

    uv run python scripts/mutate_python.py list python/fanferro/routing.py --lines 230-270
    uv run python scripts/mutate_python.py run python/fanferro/routing.py --out /tmp/mutate-routing \\
        --tests tests/unit/test_routing.py tests/integration/test_batches.py --pytest-args="-n 4"
    uv run python scripts/mutate_python.py show python/fanferro/routing.py 12 --lines 230-270

A survivor of a narrow ``--tests`` selection may be killed elsewhere: check it against all of
``tests/unit`` and ``tests/integration`` (``-m "not e2e"``) before writing a test for it.
"""

from __future__ import annotations

import argparse
import ast
import concurrent.futures
import io
import json
import os
import queue
import shlex
import shutil
import subprocess
import sys
import tokenize
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

OPERATORS = {
    "==": "!=", "!=": "==", "<": "<=", "<=": "<", ">": ">=", ">=": ">",
    "+": "-", "-": "+", "*": "/", "/": "*", "//": "/", "%": "/",
    "+=": "-=", "-=": "+=", "|": "&", "&": "|",
}  # fmt: skip
KEYWORDS = {"and": "or", "or": "and", "True": "False", "False": "True", "break": "continue", "continue": "break"}
IGNORED = shutil.ignore_patterns(".git", "target", ".venv", "__pycache__", "node_modules", ".*_cache")

type Position = tuple[int, int]


@dataclass(frozen=True, slots=True)
class Mutant:
    """One change to a file: ``old`` at ``line``:``column`` becomes ``new``."""

    id: int
    line: int
    column: int
    old: str
    new: str
    source: str
    """The whole mutated file."""

    def describe(self, text: str) -> str:
        line = text.splitlines()[self.line - 1].strip()
        return f"{self.id:4} L{self.line}: {self.old!r} -> {self.new!r}   {line}"


def _skipped_spans(tree: ast.Module) -> list[tuple[Position, Position]]:
    """Source spans whose tokens are not mutated."""
    spans: list[tuple[Position, Position]] = []

    def skip(node: ast.AST | None) -> None:
        if isinstance(node, ast.expr | ast.stmt | ast.arg | ast.type_param):
            end = (node.end_lineno or node.lineno, node.end_col_offset or 0)
            spans.append(((node.lineno, node.col_offset), end))

    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            names = {getattr(decorator, "id", getattr(decorator, "attr", None)) for decorator in node.decorator_list}
            if "overload" in names:
                skip(node)
                continue
            arguments = node.args
            for argument in [*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs]:
                skip(argument.annotation)
            for argument in (arguments.vararg, arguments.kwarg):
                skip(argument.annotation if argument else None)
            skip(node.returns)
            for parameter in node.type_params:
                skip(parameter)
        elif isinstance(node, ast.ClassDef):
            for parameter in node.type_params:
                skip(parameter)
        elif isinstance(node, ast.AnnAssign):
            skip(node.annotation)
        elif isinstance(node, ast.TypeAlias) or _is_type_checking_block(node):
            skip(node)
    return spans


def _is_type_checking_block(node: ast.AST) -> bool:
    return isinstance(node, ast.If) and isinstance(node.test, ast.Name) and node.test.id == "TYPE_CHECKING"


def _parameter_stars(tree: ast.Module) -> set[Position]:
    """Positions of the bare ``*`` of keyword-only parameters (left alone)."""
    stars: set[Position] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda) and node.args.kwonlyargs:
            first = node.args.kwonlyargs[0]
            stars.add((first.lineno, first.col_offset))
    return stars


def mutants(path: Path, lines: list[tuple[int, int]] | None = None) -> list[Mutant]:
    """The mutants of ``path`` (within ``lines``, inclusive ranges) that compile, in source order."""
    text = path.read_text(encoding="utf-8")
    tree = ast.parse(text)
    spans = _skipped_spans(tree)
    keyword_only = _parameter_stars(tree)
    tokens = list(tokenize.generate_tokens(io.StringIO(text).readline))
    rows = text.splitlines(keepends=True)
    found: list[Mutant] = []
    for index, token in enumerate(tokens):
        (row, column), (end_row, end_column) = token.start, token.end
        if end_row != row or (lines and not any(first <= row <= last for first, last in lines)):
            continue
        if any(start <= token.start < end for start, end in spans):
            continue
        new = _replacement(tokens, index)
        if new is None:
            continue
        if token.string == "*" and _next_significant(tokens, index) in keyword_only:
            continue
        if new == "" and rows[row - 1][end_column : end_column + 1] == " ":
            end_column += 1  # `not x` -> `x`
        mutated = list(rows)
        mutated[row - 1] = rows[row - 1][:column] + new + rows[row - 1][end_column:]
        source = "".join(mutated)
        try:
            compile(source, str(path), "exec", dont_inherit=True)
        except SyntaxError:  # `for x not in y`, `**kwargs` -> `/*kwargs`...
            continue
        found.append(Mutant(len(found), row, column, token.string, new, source))
    return found


def _replacement(tokens: list[tokenize.TokenInfo], index: int) -> str | None:
    token = tokens[index]
    if token.type == tokenize.OP:
        return OPERATORS.get(token.string)
    if token.type == tokenize.NAME:
        if token.string in KEYWORDS:
            return KEYWORDS[token.string]
        if token.string == "not":
            return ""
        if token.string == "is" and tokens[index + 1].string != "not":
            return "is not"
        if token.string == "in" and tokens[index - 1].string != "not":
            return "not in"
        return None
    if token.type == tokenize.NUMBER:
        try:
            value = ast.literal_eval(token.string)
        except ValueError:
            return None
        return repr(value + 1) if isinstance(value, int | float) else None
    return None


def _next_significant(tokens: list[tokenize.TokenInfo], index: int) -> Position | None:
    for token in tokens[index + 1 :]:
        if token.type == tokenize.NAME:
            return token.start
        if token.type not in (tokenize.NL, tokenize.NEWLINE, tokenize.COMMENT) and token.string != ",":
            return None
    return None


def _parse_lines(value: str | None) -> list[tuple[int, int]] | None:
    if not value:
        return None
    ranges: list[tuple[int, int]] = []
    for part in value.split(","):
        first, _, last = part.partition("-")
        ranges.append((int(first), int(last or first)))
    return ranges


def _run_tests(copy: Path, tests: list[str], pytest_args: list[str], timeout: float) -> str:
    environment = os.environ | {"PYTHONPATH": str(copy / "python"), "PYTHONDONTWRITEBYTECODE": "1"}
    command = [sys.executable, "-m", "pytest", "-x", "-q", "-m", "not e2e", "-p", "no:cacheprovider"]
    try:
        result = subprocess.run(
            [*command, *pytest_args, *tests], cwd=copy, env=environment, capture_output=True, timeout=timeout
        )
    except subprocess.TimeoutExpired:
        return "timeout"
    if result.returncode == 2 and b"stopping after 1 failures" in result.stdout:
        return "killed"  # how pytest-xdist ends a run with -x
    return {0: "survived", 1: "killed"}.get(result.returncode, f"error ({result.returncode})")


def run(arguments: argparse.Namespace, target: Path, found: list[Mutant]) -> int:
    out = Path(arguments.out)
    out.mkdir(parents=True, exist_ok=True)
    copies: queue.Queue[Path] = queue.Queue()
    for number in range(arguments.workers):
        copy = out / f"copy{number}"
        if not copy.exists():
            shutil.copytree(ROOT, copy, ignore=IGNORED, symlinks=True)
        copies.put(copy)
    tests: list[str] = arguments.tests or ["tests/unit", "tests/integration"]
    pytest_args = shlex.split(arguments.pytest_args)
    baseline = copies.get()
    status = _run_tests(baseline, tests, pytest_args, arguments.timeout)
    copies.put(baseline)
    if status != "survived":
        print(f"the tests do not pass without mutants ({status})", file=sys.stderr)
        return 1
    results = out / "results.jsonl"
    done = (
        {json.loads(line)["id"] for line in results.read_text(encoding="utf-8").splitlines()}
        if results.exists()
        else set()
    )
    pending = [mutant for mutant in found if mutant.id not in done]
    print(f"{len(pending)} of {len(found)} mutants to test", flush=True)
    original = target.read_text(encoding="utf-8")
    relative = target.relative_to(ROOT)
    text = original

    def test(mutant: Mutant) -> tuple[Mutant, str]:
        copy = copies.get()
        try:
            (copy / relative).write_text(mutant.source, encoding="utf-8")
            try:
                return mutant, _run_tests(copy, tests, pytest_args, arguments.timeout)
            finally:
                (copy / relative).write_text(original, encoding="utf-8")
        finally:
            copies.put(copy)

    counts: dict[str, int] = {}
    with concurrent.futures.ThreadPoolExecutor(arguments.workers) as pool, results.open("a", encoding="utf-8") as log:
        for future in concurrent.futures.as_completed([pool.submit(test, mutant) for mutant in pending]):
            mutant, status = future.result()
            counts[status] = counts.get(status, 0) + 1
            log.write(json.dumps({"id": mutant.id, "line": mutant.line, "old": mutant.old, "new": mutant.new,
                                  "status": status}) + "\n")  # fmt: skip
            log.flush()
            if status != "killed":
                print(f"{status}: {mutant.describe(text)}", flush=True)
    print(", ".join(f"{count} {status}" for status, count in sorted(counts.items())), flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("command", choices=["list", "show", "apply", "run"])
    parser.add_argument("file", help="the module to mutate, relative to the repository")
    parser.add_argument("id", nargs="?", type=int, help="the mutant (show, apply)")
    parser.add_argument("--lines", help="only these lines, as ranges: 120-180,300-320 (ids depend on it)")
    parser.add_argument("--out", help="where the copies and results go (run), or the tree to write to (apply)")
    parser.add_argument("--tests", nargs="+", help="test files or directories (default: unit and integration)")
    parser.add_argument("--pytest-args", default="", help='more pytest arguments, e.g. "-n 4"')
    parser.add_argument("--workers", type=int, default=3, help="mutants tested at once (default 3)")
    parser.add_argument("--timeout", type=float, default=300.0, help="seconds before a test run counts as hung")
    arguments = parser.parse_args(argv)
    target = (ROOT / arguments.file).resolve()
    found = mutants(target, _parse_lines(arguments.lines))
    text = target.read_text(encoding="utf-8")
    if arguments.command == "list":
        for mutant in found:
            print(mutant.describe(text))
        print(f"{len(found)} mutants", file=sys.stderr)
        return 0
    if arguments.command in ("show", "apply"):
        if arguments.id is None or not 0 <= arguments.id < len(found):
            parser.error(f"give a mutant id from 0 to {len(found) - 1}")
        mutant = found[arguments.id]
        if arguments.command == "show":
            print(mutant.describe(text))
        else:
            if not arguments.out:
                parser.error("apply needs --out, the root of a copy of the repository")
            (Path(arguments.out) / target.relative_to(ROOT)).write_text(mutant.source, encoding="utf-8")
        return 0
    if not arguments.out:
        parser.error("run needs --out")
    return run(arguments, target, found)


if __name__ == "__main__":
    sys.exit(main())
