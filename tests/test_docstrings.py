"""Contract tests for bilingual parameter documentation."""

from __future__ import annotations

import ast
import re
import unittest
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[1] / "segpull"


def parameterized_functions() -> list[tuple[Path, ast.FunctionDef, list[str], set[str]]]:
    rows: list[tuple[Path, ast.FunctionDef, list[str], set[str]]] = []
    for path in sorted(PACKAGE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            args = [
                arg.arg
                for arg in [*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs]
                if arg.arg not in {"self", "cls"}
            ]
            if not args and node.args.vararg is None and node.args.kwarg is None:
                continue
            names = list(args)
            defaulted = set(args[-len(node.args.defaults):]) if node.args.defaults else set()
            defaulted.update(
                arg.arg
                for arg, default in zip(node.args.kwonlyargs, node.args.kw_defaults)
                if default is not None
            )
            if node.args.vararg is not None:
                names.append("*" + node.args.vararg.arg)
            if node.args.kwarg is not None:
                names.append("**" + node.args.kwarg.arg)
            rows.append((path, node, names, defaulted))
    return rows


class DocstringContractTest(unittest.TestCase):
    def test_every_parameter_has_bilingual_docs(self) -> None:
        problems: list[str] = []
        for path, node, names, defaulted in parameterized_functions():
            doc = ast.get_docstring(node) or ""
            if "Args:" not in doc:
                problems.append(f"{path}:{node.lineno} {node.name}: missing Args")
                continue
            section = doc.split("Args:", 1)[1]
            for name in names:
                match = re.search(
                    rf"(?m)^\s*{re.escape(name)}\s+\((.*)\):(.*)$",
                    section,
                )
                if match is None:
                    problems.append(f"{path}:{node.lineno} {node.name}: missing {name}")
                    continue
                kind, text = match.group(1).strip(), match.group(2)
                if not kind:
                    problems.append(f"{path}:{node.lineno} {node.name}: {name} has no type")
                if not re.search(r"[\u4e00-\u9fff]", text):
                    problems.append(f"{path}:{node.lineno} {node.name}: {name} has no Chinese")
                if "English:" not in text:
                    problems.append(f"{path}:{node.lineno} {node.name}: {name} has no English")
                if name in defaulted or name.startswith("*"):
                    if "默认" not in text or "default" not in text:
                        problems.append(f"{path}:{node.lineno} {node.name}: {name} has no default")
        self.assertEqual(problems, [], "\n".join(problems))


if __name__ == "__main__":
    unittest.main()
