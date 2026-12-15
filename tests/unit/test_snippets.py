"""The Python code the documentation shows compiles, and the complete examples run.

`scripts/check_snippets.py` finds the snippets (and type-checks them, in CI's lint job). Here each
one is compiled, and those marked ``python run`` run on the memory broker: ``fanferro.Client``
builds memory clients, and ``run()`` of consumers and clients processes what their queues hold
until they are idle instead of running until a signal. A coroutine ``main`` the snippet does not
call, and ``test_*`` coroutines, are awaited after it ran.
"""

from __future__ import annotations

import ast
import asyncio
import importlib.util
import inspect
import sys
import types
from pathlib import Path
from typing import Any, Unpack

import pytest

import fanferro
from fanferro.client import Client
from fanferro.consumer import Consumer
from fanferro.options import ClientOptions
from fanferro.testing import memory_client
from tests.global_state import restored_global_state

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


def _load(name: str) -> types.ModuleType:
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses look up their module there (Python 3.12)
    spec.loader.exec_module(module)
    return module


check_snippets = _load("check_snippets")
prelude = _load("snippet_prelude")
SNIPPETS = check_snippets.snippets()
RUNNABLE = [snippet for snippet in SNIPPETS if snippet.mode == "run"]


def test_snippets_are_found() -> None:
    assert len(SNIPPETS) >= 100
    assert len(RUNNABLE) >= 5
    assert {snippet.path for snippet in SNIPPETS} >= {
        "README.md",
        "python/fanferro/AGENT_GUIDE.md",
        "skills/fanferro/SKILL.md",
        "docs/guides/getting-started.md",
        "python/fanferro/testing.py",
    }


@pytest.mark.parametrize("snippet", SNIPPETS, ids=lambda snippet: snippet.name)
def test_snippet_compiles(snippet: Any) -> None:
    check_snippets.compile_snippet(snippet)


def _calls_main(code: str) -> bool:
    return any(
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "main"
        for node in ast.walk(ast.parse(code))
    )


@pytest.mark.parametrize("snippet", RUNNABLE, ids=lambda snippet: snippet.name)
def test_snippet_runs(snippet: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    clients: list[Client] = []

    def client(**options: Unpack[ClientOptions]) -> Client:
        created = memory_client(**options)
        clients.append(created)
        return created

    async def run_consumer(self: Consumer, *, install_signal_handlers: bool = True) -> None:
        await self.run_until_idle(pending=True)

    async def run_client(self: Client, *consumers: Consumer, install_signal_handlers: bool = True) -> None:
        for consumer in consumers or self.consumers:
            await consumer.run_until_idle(pending=True)

    monkeypatch.setattr(fanferro, "Client", client)
    monkeypatch.setattr(Consumer, "run", run_consumer)
    monkeypatch.setattr(Client, "run", run_client)

    module = types.ModuleType("__main__")
    module.__dict__.update(
        {name: getattr(prelude, name) for name in dir(prelude) if not name.startswith("_")},
        __name__="__main__",
        __file__=snippet.path,
    )
    monkeypatch.setitem(sys.modules, "__main__", module)  # for the classes the snippet defines
    with restored_global_state():
        result = eval(check_snippets.compile_snippet(snippet), module.__dict__)
        if inspect.iscoroutine(result):
            asyncio.run(result)
        main = module.__dict__.get("main")
        if inspect.iscoroutinefunction(main) and not _calls_main(snippet.code):
            asyncio.run(main())
        tests = [test for name, test in module.__dict__.items() if name.startswith("test_")]
        for test in tests:
            if inspect.iscoroutinefunction(test):
                asyncio.run(test())
    if tests:
        return  # tests assert what they expect, failures of handlers included
    for created in clients:
        for consumer in created.consumers:
            stats = consumer.stats()
            assert (stats.failed, stats.unroutable, stats.decode_failures) == (0, 0, 0), stats


def test_markdown_blocks_and_their_modes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(check_snippets, "ROOT", tmp_path)
    document = tmp_path / "guide.md"
    document.write_text(
        "Text\n\n```python\nchecked = 1\n```\n\n```python run\nran = 2\n```\n\n"
        "* item\n\n  ```python fragment\n  shown = 3\n  ```\n\n```bash\nnot_python\n```\n",
        encoding="utf-8",
    )
    found = list(check_snippets.markdown_snippets(document))
    assert [(snippet.line, snippet.mode, snippet.code) for snippet in found] == [
        (4, "check", "checked = 1\n"),
        (8, "run", "ran = 2\n"),
        (14, "fragment", "shown = 3\n"),
    ]
    document.write_text("```python runnable\nx = 1\n```\n", encoding="utf-8")
    with pytest.raises(ValueError, match="unknown snippet mode 'runnable'"):
        list(check_snippets.markdown_snippets(document))


def test_docstring_examples_and_their_modes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(check_snippets, "ROOT", tmp_path)
    module = tmp_path / "module.py"
    module.write_text(
        '"""A module.\n\nExample::\n\n    checked = 1\n\n.. snippet: fragment\n\nOther::\n\n'
        '    shown = 2\n\n.. code-block:: text\n\n    not python\n"""\n\n\n'
        'def f() -> None:\n    """Runs.\n\n    .. snippet: run\n\n    Example::\n\n        ran = 3\n    """\n',
        encoding="utf-8",
    )
    found = list(check_snippets.docstring_snippets(module))
    assert [(snippet.line, snippet.mode, snippet.code) for snippet in found] == [
        (5, "check", "checked = 1\n"),
        (11, "fragment", "shown = 2\n"),
        (26, "run", "ran = 3\n"),
    ]


def test_a_renamed_api_fails_the_type_check() -> None:
    snippets = [
        check_snippets.Snippet("doc.md", 10, 'orders = client.topik("orders")\n', "check"),
        check_snippets.Snippet(
            "doc.md", 20, "await queue.send(order, delay=3)\nawait topic.publish(order, delay=3)\n", "check"
        ),
        check_snippets.Snippet("doc.md", 30, "from fanferro.testing import drain_queue\n", "check"),
        check_snippets.Snippet("doc.md", 40, "await consumer.run()\n", "check"),
    ]
    problems = check_snippets.type_check(snippets, ["pyrefly"])
    assert sorted({(problem.path, problem.line) for problem in problems}) == [
        ("doc.md", 10),
        ("doc.md", 21),
        ("doc.md", 30),
    ]
