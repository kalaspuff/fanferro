"""Check the Python code that fanferro's documentation shows against the library.

Applications (and their agents) copy what the README, the guides, the reference, the usage guide
(`fanferro guide`) and the skill show, so their code has to work. Every Python block of those files
and every example in a docstring of `python/fanferro` (an indented block after a line ending in
`::`) is a snippet, checked by what its fence says after `python`:

* ```` ```python ```` (the default): compiled, and type-checked with pyrefly, pyright (strict),
  mypy (``--strict``) and ty. Names a snippet uses without defining (`client`, `OrderPlaced`, ...)
  come from `scripts/snippet_prelude.pyi`; snippets with a top-level `await` are checked as the
  body of an `async def`.
* ```` ```python run ````: also run, on the memory broker, by `tests/unit/test_snippets.py`: it
  must be complete but for the message classes (and `fanferro`) that `scripts/snippet_prelude.py`
  provides at run time, and `test_*` coroutine functions it defines are called too.
* ```` ```python fragment ````: only compiled, for code that deliberately can't type-check (it
  shows a mistake, or leaves out what it can't know); say why next to the block.

Docstring examples are type-checked; a docstring line ``.. snippet: fragment`` or ``.. snippet:
run`` before the ``::`` line marks the example after it instead.

Usage::

    uv run python scripts/check_snippets.py                  # type-check with every checker
    uv run python scripts/check_snippets.py --checker pyrefly --checker pyright
    uv run python scripts/check_snippets.py --list           # every snippet and its mode
    uv run python scripts/check_snippets.py --keep DIR       # write the checked files to DIR
"""

from __future__ import annotations

import argparse
import ast
import builtins
import json
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from collections.abc import Iterator

ROOT = Path(__file__).resolve().parents[1]
PRELUDE = ROOT / "scripts" / "snippet_prelude.pyi"
PRELUDE_MODULE = "snippet_prelude"

type Mode = Literal["check", "run", "fragment"]
MODES: dict[str, Mode] = {"": "check", "run": "run", "fragment": "fragment"}

# Markdown files whose code applications copy. ADRs are records of decisions as they were made.
MARKDOWN = ("README.md", "python/fanferro/AGENT_GUIDE.md", "skills/fanferro/SKILL.md")
MARKDOWN_GLOBS = ("docs/*.md", "docs/guides/*.md", "docs/reference/*.md", "docs/parity/README.md")

FENCE = re.compile(r"^(?P<indent> *)(?P<fence>```+|~~~+)\s*(?P<info>[^`]*)$")
DIRECTIVE = re.compile(r"^\s*\.\. snippet: (?P<mode>\w+)\s*$")


@dataclass(frozen=True)
class Snippet:
    """A Python code example of the documentation."""

    path: str
    """File it is in, relative to the repository root."""
    line: int
    """Line of its first line of code in that file (1-based)."""
    code: str
    mode: Mode

    @property
    def name(self) -> str:
        """``path:line``, as errors refer to it."""
        return f"{self.path}:{self.line}"

    @property
    def module(self) -> str:
        """A module name unique to the snippet."""
        stem = re.sub(r"\W", "_", self.path.removesuffix(".md").removesuffix(".py")).lower()
        return f"snippet_{stem}_{self.line}"


def markdown_files() -> list[Path]:
    """The Markdown files whose Python blocks are snippets."""
    files = [ROOT / name for name in MARKDOWN]
    for pattern in MARKDOWN_GLOBS:
        files.extend(sorted(ROOT.glob(pattern)))
    return files


def markdown_snippets(path: Path) -> Iterator[Snippet]:
    """The Python blocks of a Markdown file."""
    relative = path.relative_to(ROOT).as_posix()
    lines = path.read_text(encoding="utf-8").splitlines()
    index = 0
    while index < len(lines):
        opening = FENCE.match(lines[index])
        index += 1
        if opening is None:
            continue
        fence, indent = opening["fence"], len(opening["indent"])
        language, _, rest = opening["info"].strip().partition(" ")
        start = index
        while index < len(lines) and not lines[index].strip().startswith(fence):
            index += 1
        body = [line[indent:] for line in lines[start:index]]
        index += 1
        if language not in {"python", "py"}:
            continue
        marker = rest.strip()
        if marker not in MODES:
            raise ValueError(f"{relative}:{start}: unknown snippet mode {marker!r} (use run or fragment)")
        yield Snippet(relative, start + 1, "\n".join(body) + "\n", MODES[marker])


def _docstrings(tree: ast.Module) -> Iterator[ast.Constant]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef) and node.body:
            first = node.body[0]
            if (
                isinstance(first, ast.Expr)
                and isinstance(first.value, ast.Constant)
                and isinstance(first.value.value, str)
            ):
                yield first.value


def docstring_snippets(path: Path) -> Iterator[Snippet]:
    """The examples in the docstrings of a module: indented blocks after a line ending in ``::``."""
    relative = path.relative_to(ROOT).as_posix()
    source = path.read_text(encoding="utf-8")
    source_lines = source.splitlines()
    for docstring in _docstrings(ast.parse(source)):
        # The raw lines, so that line numbers stay those of the file.
        first = docstring.lineno - 1
        lines = source_lines[first : docstring.end_lineno]
        mode: Mode = "check"
        index = 0
        while index < len(lines):
            line = lines[index]
            index += 1
            directive = DIRECTIVE.match(line)
            if directive is not None:
                if directive["mode"] not in MODES or directive["mode"] == "":
                    raise ValueError(f"{relative}:{first + index}: unknown snippet mode {directive['mode']!r}")
                mode = MODES[directive["mode"]]
                continue
            if not line.rstrip().endswith("::"):
                continue
            outer = len(line) - len(line.lstrip())
            while index < len(lines) and not lines[index].strip():
                index += 1
            start = index
            block: list[str] = []
            while index < len(lines):
                current = lines[index]
                if current.strip() and len(current) - len(current.lstrip()) <= outer:
                    break
                block.append(current)
                index += 1
            while block and not block[-1].strip():
                block.pop()
            if block and block[-1].rstrip().endswith(('"""', "'''")):
                # The docstring ends on the block's last line.
                block[-1] = block[-1].rstrip()[:-3]
            code = _dedent(block)
            if code.strip() and not code.lstrip().startswith(("$", "uv ", "pip ", "fanferro ")):
                yield Snippet(relative, first + start + 1, code, mode)
            mode = "check"


def _dedent(lines: list[str]) -> str:
    indents = [len(line) - len(line.lstrip()) for line in lines if line.strip()]
    margin = min(indents, default=0)
    return "\n".join(line[margin:] for line in lines) + "\n"


def snippets() -> list[Snippet]:
    """Every snippet of the documentation, in a stable order."""
    found: list[Snippet] = []
    for path in markdown_files():
        found.extend(markdown_snippets(path))
    for path in sorted((ROOT / "python" / "fanferro").rglob("*.py")):
        found.extend(docstring_snippets(path))
    return found


def compile_snippet(snippet: Snippet) -> object:
    """Compile a snippet as a module that may ``await`` at its top level; raises ``SyntaxError``."""
    return compile(snippet.code, snippet.name, "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT, dont_inherit=True)


def compiles(snippet: Snippet) -> bool:
    """Whether a snippet compiles."""
    try:
        compile_snippet(snippet)
    except SyntaxError:
        return False
    return True


# ---------------------------------------------------------------------------------------------
# Type checking


class _Names(ast.NodeVisitor):
    """The names a module binds anywhere, and those it loads."""

    def __init__(self) -> None:
        self.bound: set[str] = set()
        self.loaded: set[str] = set()

    def visit_Name(self, node: ast.Name) -> None:
        (self.loaded if isinstance(node.ctx, ast.Load) else self.bound).add(node.id)

    def _bind(self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) -> None:
        self.bound.add(node.name)
        self.generic_visit(node)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._bind(node)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._bind(node)

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self._bind(node)

    def visit_arg(self, node: ast.arg) -> None:
        self.bound.add(node.arg)
        self.generic_visit(node)

    def visit_alias(self, node: ast.alias) -> None:
        self.bound.add((node.asname or node.name).partition(".")[0])

    def visit_ExceptHandler(self, node: ast.ExceptHandler) -> None:
        if node.name:
            self.bound.add(node.name)
        self.generic_visit(node)

    def visit_TypeVar(self, node: ast.TypeVar) -> None:
        self.bound.add(node.name)
        self.generic_visit(node)

    def visit_TypeAlias(self, node: ast.TypeAlias) -> None:
        if isinstance(node.name, ast.Name):
            self.bound.add(node.name.id)
        self.generic_visit(node)

    def visit_MatchAs(self, node: ast.MatchAs) -> None:
        if node.name:
            self.bound.add(node.name)
        self.generic_visit(node)

    def visit_Global(self, node: ast.Global) -> None:
        self.bound.update(node.names)


def prelude_names() -> set[str]:
    """The names the prelude declares."""
    tree = ast.parse(PRELUDE.read_text(encoding="utf-8"))
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            names.add(node.name)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names.add(node.target.id)
        elif isinstance(node, ast.Assign):
            names.update(target.id for target in node.targets if isinstance(target, ast.Name))
        elif isinstance(node, ast.Import | ast.ImportFrom):
            names.update(alias.asname for alias in node.names if alias.asname)
        elif isinstance(node, ast.TypeAlias) and isinstance(node.name, ast.Name):
            names.add(node.name.id)
    return {name for name in names if not name.startswith("_")}


def _awaits_at_top_level(tree: ast.Module) -> bool:
    def visit(node: ast.AST) -> bool:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda | ast.ClassDef):
            return False
        if isinstance(node, ast.Await | ast.AsyncFor | ast.AsyncWith):
            return True
        if isinstance(node, ast.comprehension) and node.is_async:
            return True
        return any(visit(child) for child in ast.iter_child_nodes(node))

    return any(visit(statement) for statement in tree.body)


@dataclass(frozen=True)
class Prepared:
    """A snippet as the type checkers see it."""

    snippet: Snippet
    source: str
    offset: int
    """Lines added before the snippet's first line (the snippet's own lines keep their order)."""
    indent: int
    """Columns added in front of each line."""


def prepare(snippet: Snippet, declared: set[str]) -> Prepared:
    """The module the type checkers check for a snippet: imports of the prelude names it uses, and
    its code in an ``async def`` if it awaits at its top level."""
    tree = ast.parse(snippet.code)
    names = _Names()
    names.visit(tree)
    needed = sorted((names.loaded - names.bound - set(dir(builtins))) & declared)
    header: list[str] = ["from __future__ import annotations"]
    lines = snippet.code.splitlines()
    future = [index for index, line in enumerate(lines) if line.startswith("from __future__ import")]
    for index in future:
        lines[index] = ""  # hoisted: it must come first
    if needed:
        header.append(f"from {PRELUDE_MODULE} import {', '.join(needed)}")
    indent = 0
    if _awaits_at_top_level(tree):
        header.append("async def _snippet() -> None:")
        indent = 4
        lines = [f"    {line}" if line.strip() else line for line in lines]
        lines.append("    pass")  # a snippet of only comments still needs a body
    return Prepared(snippet, "\n".join([*header, *lines]) + "\n", len(header), indent)


@dataclass(frozen=True)
class Problem:
    """An error a type checker reported in a snippet."""

    checker: str
    path: str
    line: int
    message: str

    def __str__(self) -> str:
        return f"{self.path}:{self.line}: {self.checker}: {self.message}"


PYRIGHT_CONFIG = {
    "typeCheckingMode": "strict",
    "pythonVersion": "3.12",
    "enableTypeIgnoreComments": False,
    # Snippets show a piece of an application: what it leaves unused is used elsewhere.
    "reportUnusedImport": "none",
    "reportUnusedVariable": "none",
    "reportUnusedExpression": "none",
    "reportUnusedFunction": "none",
    "reportUnusedClass": "none",
    "reportPrivateUsage": "none",
}
MYPY_CONFIG = """\
[mypy]
python_version = 3.12
strict = true
# A snippet's `...` stands for code it leaves out.
disable_error_code = empty-body
"""
PYREFLY_CONFIG = """\
python-version = "3.12"
project-includes = ["."]
"""
TY_CONFIG = """\
[environment]
python-version = "3.12"

[analysis]
respect-type-ignore-comments = false
"""


def _venv_python() -> str:
    return sys.executable


def _run(command: list[str], cwd: Path) -> str:
    result = subprocess.run(command, cwd=cwd, capture_output=True, encoding="utf-8", check=False)
    if not result.stdout.strip() and result.returncode:
        raise SystemExit(f"{command[0]} failed:\n{result.stderr}")
    return result.stdout


def _tool(name: str) -> str:
    found = shutil.which(name, path=str(Path(sys.executable).parent))
    if found is None:
        raise SystemExit(f"{name} is not installed in this environment (run `uv sync`)")
    return found


def run_pyright(directory: Path) -> Iterator[tuple[str, int, str]]:
    config = {**PYRIGHT_CONFIG, "pythonPath": _venv_python()}
    (directory / "pyrightconfig.json").write_text(json.dumps(config), encoding="utf-8")
    output = _run([_tool("pyright"), "--outputjson"], directory)
    report = json.loads(output[output.index("{") :])
    for diagnostic in report["generalDiagnostics"]:
        if diagnostic["severity"] != "error":
            continue
        rule = f" ({diagnostic['rule']})" if "rule" in diagnostic else ""
        message = diagnostic["message"].replace("\n", " ").replace("\u00a0", " ")
        yield diagnostic["file"], diagnostic["range"]["start"]["line"] + 1, message + rule


def run_mypy(directory: Path) -> Iterator[tuple[str, int, str]]:
    (directory / "mypy.ini").write_text(MYPY_CONFIG, encoding="utf-8")
    files = sorted(path.name for path in directory.glob("snippet_*.py"))
    output = _run(
        [
            _tool("mypy"),
            "--config-file",
            "mypy.ini",
            "--python-executable",
            _venv_python(),
            "--no-error-summary",
            *files,
        ],
        directory,
    )
    for line in output.splitlines():
        match = re.match(r"^(?P<file>[^:]+\.pyi?):(?P<line>\d+): error: (?P<message>.*)$", line)
        if match:
            yield str(directory / match["file"]), int(match["line"]), match["message"]


def run_pyrefly(directory: Path) -> Iterator[tuple[str, int, str]]:
    (directory / "pyrefly.toml").write_text(
        PYREFLY_CONFIG + f"python-interpreter-path = {json.dumps(_venv_python())}\n", encoding="utf-8"
    )
    output = _run([_tool("pyrefly"), "check", "--output-format", "json", "--summary=none"], directory)
    report = json.loads(output[output.index("{") :])
    for error in report["errors"]:
        if error.get("severity", "error") != "error":
            continue
        yield error["path"], error["line"], f"{error['concise_description']} [{error['name']}]"


def run_ty(directory: Path) -> Iterator[tuple[str, int, str]]:
    (directory / "ty.toml").write_text(TY_CONFIG, encoding="utf-8")
    output = _run(
        [_tool("ty"), "check", "--python", _venv_python(), "--output-format", "concise", "--no-progress", "."],
        directory,
    )
    for line in output.splitlines():
        match = re.match(r"^(?P<file>[^:]+\.pyi?):(?P<line>\d+):\d+: error\[(?P<code>[\w-]+)\] (?P<message>.*)$", line)
        if match:
            yield str(directory / match["file"]), int(match["line"]), f"{match['message']} [{match['code']}]"


CHECKERS = {"pyrefly": run_pyrefly, "pyright": run_pyright, "mypy": run_mypy, "ty": run_ty}


def type_check(found: list[Snippet], checkers: list[str], keep: Path | None = None) -> list[Problem]:
    """Type-check the snippets that are not fragments with each checker."""
    declared = prelude_names()
    prepared = {
        f"{snippet.module}.py": prepare(snippet, declared)
        for snippet in found
        if snippet.mode != "fragment" and compiles(snippet)
    }
    with tempfile.TemporaryDirectory(prefix="fanferro-snippets-") as temporary:
        directory = keep or Path(temporary)
        directory.mkdir(parents=True, exist_ok=True)
        for stale in directory.glob("snippet_*.py"):
            stale.unlink()
        shutil.copy(PRELUDE, directory / f"{PRELUDE_MODULE}.pyi")
        for file, module in prepared.items():
            (directory / file).write_text(module.source, encoding="utf-8")
        problems: list[Problem] = []
        for checker in checkers:
            for file, line, message in CHECKERS[checker](directory):
                name = Path(file).name
                if name == f"{PRELUDE_MODULE}.pyi":
                    problems.append(Problem(checker, PRELUDE.relative_to(ROOT).as_posix(), line, message))
                    continue
                module = prepared.get(name)
                if module is None:
                    problems.append(Problem(checker, file, line, message))
                    continue
                own = max(line - 1 - module.offset, 0)
                problems.append(Problem(checker, module.snippet.path, module.snippet.line + own, message))
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.partition("\n")[0])
    parser.add_argument("--checker", action="append", choices=list(CHECKERS), help="default: all of them")
    parser.add_argument("--list", action="store_true", help="list the snippets and their modes")
    parser.add_argument("--keep", type=Path, help="write the modules the checkers check to this directory")
    arguments = parser.parse_args(argv)
    found = snippets()
    if arguments.list:
        for snippet in found:
            print(f"{snippet.mode:9} {snippet.name}")
        print(f"{len(found)} snippets")
        return 0
    failed = 0
    for snippet in found:
        try:
            compile_snippet(snippet)
        except SyntaxError as error:
            print(f"{snippet.path}:{snippet.line + (error.lineno or 1) - 1}: does not compile: {error.msg}")
            failed += 1
    problems = type_check(found, arguments.checker or list(CHECKERS), arguments.keep)
    for problem in sorted(set(problems), key=lambda p: (p.path, p.line, p.checker)):
        print(problem)
    counts = {mode: sum(snippet.mode == mode for snippet in found) for mode in ("check", "run", "fragment")}
    print(
        f"{len(found)} snippets ({counts['check']} type-checked, {counts['run']} run and type-checked, "
        f"{counts['fragment']} fragments): {failed} do not compile, {len(set(problems))} type errors"
    )
    return 1 if failed or problems else 0


if __name__ == "__main__":
    sys.exit(main())
