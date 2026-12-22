# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
"""Local lint consumers must resolve their declared tools."""

from __future__ import annotations

import ast
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from tests._secret_discipline import assert_text_omits

ROOT = Path(__file__).parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
PRE_COMMIT = ROOT / ".pre-commit-config.yaml"
REVIEW_PATTERNS = ROOT / "scripts" / "check-review-patterns"

# Bare program name: subprocess resolves it through the PATH below, not the caller's.
_SCAN_ARGV = ["bash", str(REVIEW_PATTERNS), "scan"]
_RESTRICTED_PATH = "/usr/bin:/bin"
# The PATH alone does not isolate the prerequisite: a host with /usr/bin/opengrep resolves it.
_MISSING_OPENGREP = "opengrep-that-this-test-never-installs"

_REMOTE_ZIZMOR_HOOK = "https://github.com/zizmorcore/zizmor-pre-commit"
# Local hooks run behind TLS interception; CI runners do not, so CI passes no certificate flag.
_ZIZMOR_HOOK_PREFIX = ["uv", "run", "--locked", "--system-certs", "--", "zizmor"]
_ZIZMOR_CI_PREFIX = ["uv", "run", "--locked", "--", "zizmor"]
_UV_CERTIFICATE_FLAG = re.compile(r"(?<![\w-])--(?:native-tls|system-certs)(?![\w-])")
_ZIZMOR_COLLECTIONS = {"workflows", "actions", "dependabot"}
_INTERPRETER_NAMES = {"bash", "env", "python", "python3", "sh", "zsh"}


def _pinned_partial_paths() -> set[str]:
    """Read the pin from the script itself: a second copy here would drift silently."""
    block = re.search(r"^expected_partial_paths = (\{.*?^\})", REVIEW_PATTERNS.read_text(encoding="utf-8"), re.M | re.S)
    assert block is not None, "check-review-patterns no longer declares expected_partial_paths"
    return ast.literal_eval(block.group(1))


_EXPECTED_PARTIAL_PATHS = _pinned_partial_paths()
_PINNED_PARTIAL_PATH = sorted(_EXPECTED_PARTIAL_PATHS)[0]
_UNPINNED_PARTIAL_PATH = "scratch/unpinned-review-pattern.py"
assert _UNPINNED_PARTIAL_PATH not in _EXPECTED_PARTIAL_PATHS


def _write_opengrep_stub(
    tmp_path: Path,
    partial_paths: set[str],
    *,
    results: list[dict[str, object]] | None = None,
    errors: list[dict[str, object]] | None = None,
    exit_code: int = 0,
) -> tuple[Path, Path]:
    payload = {
        "errors": [
            {
                "path": path,
                "type": ["PartialParsing", []],
            }
            for path in sorted(partial_paths)
        ]
        + (errors or []),
        "results": results or [],
    }
    stub = tmp_path / "opengrep-stub"
    invocations = tmp_path / "invocations"
    stub.write_text(
        "#!/usr/bin/env python3\n"
        "import json\n"
        "import sys\n"
        "from pathlib import Path\n"
        f"with Path({str(invocations)!r}).open('a', encoding='utf-8') as stream:\n"
        "    stream.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        f"print(json.dumps({payload!r}))\n"
        f"raise SystemExit({exit_code})\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return stub, invocations


def _ci_zizmor_command() -> list[str]:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    commands = [
        shlex.split(step["run"])
        for job in workflow["jobs"].values()
        for step in job.get("steps", [])
        if isinstance(step.get("run"), str) and re.search(r"(?<![\w-])zizmor(?![\w-])", step["run"])
    ]
    assert len(commands) == 1, f"expected one Zizmor CI invocation, found: {commands}"
    return commands[0]


def test_ci_runs_uv_without_a_certificate_flag():
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    flagged = [
        step["run"]
        for job in workflow["jobs"].values()
        for step in job.get("steps", [])
        if isinstance(step.get("run"), str) and _UV_CERTIFICATE_FLAG.search(step["run"])
    ]
    assert flagged == []


def _workflow_triggers(workflow: dict) -> dict | list | str:
    # YAML 1.1 loads a bare `on:` key as boolean True; a quoted "on" key stays a string.
    return workflow.get(True) or workflow.get("on") or {}


def _workflows_with_blocked_trigger(directory: Path) -> list[str]:
    return [
        path.name
        for path in sorted(directory.glob("*.y*ml"))
        if "pull_request_target" in _workflow_triggers(yaml.safe_load(path.read_text(encoding="utf-8")))
    ]


def test_no_workflow_uses_a_trigger_that_github_blocks_on_public_repositories():
    # GitHub refuses to start a pull_request_target run on a public repository by default.
    assert _workflows_with_blocked_trigger(WORKFLOW.parent) == []


@pytest.mark.parametrize("on_key", ["on", '"on"', "'on'"])
def test_blocked_trigger_check_reads_bare_and_quoted_on_keys(tmp_path, on_key):
    (tmp_path / "title.yml").write_text(f"{on_key}:\n  pull_request_target: {{}}\njobs: {{}}\n", encoding="utf-8")
    assert _workflows_with_blocked_trigger(tmp_path) == ["title.yml"]


def test_zizmor_consumers_share_locked_uv_dependency():
    config = yaml.safe_load(PRE_COMMIT.read_text(encoding="utf-8"))
    assert all(repository["repo"] != _REMOTE_ZIZMOR_HOOK for repository in config["repos"])

    hooks = [
        hook
        for repository in config["repos"]
        if repository["repo"] == "local"
        for hook in repository["hooks"]
        if hook["id"] == "zizmor"
    ]
    assert len(hooks) == 1, f"expected one local Zizmor hook, found: {hooks}"
    hook = hooks[0]
    assert shlex.split(hook["entry"]) == _ZIZMOR_HOOK_PREFIX
    assert hook["language"] == "system"
    assert hook["types"] == ["yaml"]
    assert hook["pass_filenames"] is True
    assert hook["require_serial"] is True
    assert hook["args"] == ["--no-progress"]

    hook_files = re.compile(hook["files"])
    for path in (
        ".github/workflows/ci.yml",
        ".github/dependabot.yml",
        "action.yml",
        "action.yaml",
    ):
        assert hook_files.search(path), f"the Zizmor hook omits {path}"
    assert hook_files.search("tools/release/action.yml")
    assert not hook_files.search("deployment.yaml")

    ci_command = _ci_zizmor_command()
    assert ci_command[: len(_ZIZMOR_CI_PREFIX)] == _ZIZMOR_CI_PREFIX
    assert "--no-progress" in ci_command
    assert ci_command[-1] == "."
    collections = {token.removeprefix("--collect=") for token in ci_command if token.startswith("--collect=")}
    assert collections == _ZIZMOR_COLLECTIONS


def test_outcome_exception_alias_guard_runs_before_commit() -> None:
    config = yaml.safe_load(PRE_COMMIT.read_text(encoding="utf-8"))
    hooks = [
        hook
        for repository in config["repos"]
        if repository["repo"] == "local"
        for hook in repository["hooks"]
        if hook["id"] == "outcome-exception-alias-guard"
    ]
    assert len(hooks) == 1
    hook = hooks[0]
    command = shlex.split(hook["entry"])
    assert command[:5] == ["uv", "run", "--locked", "--system-certs", "--"]
    assert command[5] == "pytest"
    assert "tests/core/test_importer_failure_sinks.py::test_guarded_modules_never_log_raw_exception_text" in command
    assert "tests/core/test_importer_failure_sinks.py::test_importer_never_logs_raw_exception_text" in command
    assert hook["pass_filenames"] is False
    hook_files = re.compile(hook["files"])
    assert hook_files.search("nso_adapter/core/removal.py")
    assert hook_files.search("tests/core/test_importer_failure_sinks.py")


def test_review_pattern_hook_resolves_its_interpreter_through_the_restricted_path() -> None:
    """``/usr/bin/bash`` is absent on macOS, and an absolute program ignores the PATH below."""
    assert os.path.dirname(_SCAN_ARGV[0]) == "", "the interpreter must resolve through the supplied PATH"


def _assert_subprocess_argv_interpreters_resolve_through_path(root: Path) -> None:
    violations = []
    for source_path in sorted((root / "tests").rglob("*.py")):
        tree = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
        argv_literals = {
            target.id: statement.value
            for statement in tree.body
            if isinstance(statement, ast.Assign) and isinstance(statement.value, (ast.List, ast.Tuple))
            for target in statement.targets
            if isinstance(target, ast.Name)
        }
        for call in ast.walk(tree):
            if not (
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Attribute)
                and isinstance(call.func.value, ast.Name)
                and call.func.value.id == "subprocess"
                and call.func.attr in {"Popen", "check_call", "check_output", "run"}
            ):
                continue
            argv = (
                call.args[0]
                if call.args
                else next(
                    (keyword.value for keyword in call.keywords if keyword.arg == "args"),
                    None,
                )
            )
            if isinstance(argv, ast.BinOp) and isinstance(argv.op, ast.Add):
                argv = argv.left
            if isinstance(argv, ast.Name):
                argv = argv_literals.get(argv.id)
            if not isinstance(argv, (ast.List, ast.Tuple)) or not argv.elts:
                continue
            interpreter = argv.elts[0]
            if (
                isinstance(interpreter, ast.Constant)
                and isinstance(interpreter.value, str)
                and interpreter.value.startswith("/")
                and Path(interpreter.value).name in _INTERPRETER_NAMES
            ):
                violations.append(f"{source_path.relative_to(root)}:{call.lineno}")

    assert not violations, "absolute interpreter argv literals:\n" + "\n".join(violations)


def test_subprocess_argv_literals_resolve_interpreters_through_path() -> None:
    _assert_subprocess_argv_interpreters_resolve_through_path(ROOT)


@pytest.mark.parametrize("argv", ["_ARGV", "_ARGV + ['true']"], ids=["named", "concatenated"])
@pytest.mark.parametrize("method", ["run", "check_call"])
def test_subprocess_argv_audit_reads_module_level_constants(tmp_path: Path, argv: str, method: str) -> None:
    test_dir = tmp_path / "tests"
    test_dir.mkdir()
    (test_dir / "test_named.py").write_text(
        f'_ARGV = ["/usr/bin/bash"]\nsubprocess.{method}({argv})\n', encoding="utf-8"
    )

    with pytest.raises(AssertionError, match=r"tests/test_named.py:2"):
        _assert_subprocess_argv_interpreters_resolve_through_path(tmp_path)


def test_review_pattern_hook_explains_its_opengrep_prerequisite() -> None:
    result = subprocess.run(
        _SCAN_ARGV,
        check=False,
        capture_output=True,
        text=True,
        env={"PATH": _RESTRICTED_PATH, "OPENGREP_BIN": _MISSING_OPENGREP},
    )

    assert result.returncode == 127
    assert result.stderr.strip() == "OpenGrep is required. Install it or set OPENGREP_BIN. See README.md."


def test_review_pattern_test_mode_explains_its_pyyaml_prerequisite(tmp_path) -> None:
    """`language: system` means the PATH python3, which need not be the project environment."""
    planted = tmp_path / "opengrep"
    planted.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    planted.chmod(0o755)
    without_yaml = tmp_path / "python3"
    without_yaml.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    without_yaml.chmod(0o755)

    result = subprocess.run(
        ["bash", str(REVIEW_PATTERNS), "test"],
        check=False,
        capture_output=True,
        text=True,
        env={"PATH": f"{tmp_path}:{_RESTRICTED_PATH}"},
    )

    assert result.returncode == 127
    assert result.stderr.strip() == (
        "PyYAML is required for 'test' mode. Install it into the python3 on PATH. See README.md."
    )


def test_the_opengrep_prerequisite_holds_where_opengrep_is_on_the_path(tmp_path):
    """The restricted PATH is this host's layout, not a guarantee: some carry /usr/bin/opengrep."""
    planted = tmp_path / "opengrep"
    planted.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    planted.chmod(0o755)

    result = subprocess.run(
        _SCAN_ARGV,
        check=False,
        capture_output=True,
        text=True,
        env={"PATH": f"{tmp_path}:{_RESTRICTED_PATH}", "OPENGREP_BIN": _MISSING_OPENGREP},
    )

    assert result.returncode == 127
    assert result.stderr.strip() == "OpenGrep is required. Install it or set OPENGREP_BIN. See README.md."


@pytest.mark.parametrize(
    ("partial_paths", "changed_path", "heading"),
    [
        (
            _EXPECTED_PARTIAL_PATHS | {"scratch/new-pep695.py"},
            "scratch/new-pep695.py",
            "New partially analysed files:",
        ),
        (
            _EXPECTED_PARTIAL_PATHS - {_PINNED_PARTIAL_PATH},
            _PINNED_PARTIAL_PATH,
            "Expected partially analysed files no longer reported:",
        ),
    ],
)
def test_review_pattern_scan_rejects_partial_parse_drift(
    tmp_path: Path,
    partial_paths: set[str],
    changed_path: str,
    heading: str,
) -> None:
    stub, _invocations = _write_opengrep_stub(tmp_path, partial_paths)

    result = subprocess.run(
        _SCAN_ARGV,
        check=False,
        capture_output=True,
        text=True,
        env=os.environ | {"OPENGREP_BIN": str(stub)},
    )

    assert result.returncode != 0
    assert "kb #1718" in result.stderr
    assert heading in result.stderr
    assert changed_path in result.stderr
    for unchanged_path in _EXPECTED_PARTIAL_PATHS & partial_paths:
        assert_text_omits(result.stderr, [unchanged_path])


def test_review_pattern_scan_accepts_the_pinned_partial_paths(tmp_path: Path) -> None:
    stub, _invocations = _write_opengrep_stub(tmp_path, _EXPECTED_PARTIAL_PATHS)

    result = subprocess.run(
        _SCAN_ARGV,
        check=False,
        capture_output=True,
        text=True,
        env=os.environ | {"OPENGREP_BIN": str(stub)},
    )

    assert result.returncode == 0
    expected = f"OpenGrep partial-parse pin matches exactly ({len(_EXPECTED_PARTIAL_PATHS)} files)."
    assert result.stdout.strip() == expected
    assert not result.stderr


@pytest.mark.parametrize(
    ("target", "partial_paths", "expected_count"),
    [
        (_UNPINNED_PARTIAL_PATH, set(), 0),
        (_PINNED_PARTIAL_PATH, {_PINNED_PARTIAL_PATH}, 1),
    ],
)
def test_review_pattern_targeted_scan_checks_only_pins_in_scope(
    tmp_path: Path,
    target: str,
    partial_paths: set[str],
    expected_count: int,
) -> None:
    stub, invocations = _write_opengrep_stub(tmp_path, partial_paths)

    result = subprocess.run(
        _SCAN_ARGV + [target],
        check=False,
        capture_output=True,
        text=True,
        env=os.environ | {"OPENGREP_BIN": str(stub)},
    )

    assert result.returncode == 0
    noun = "file" if expected_count == 1 else "files"
    assert result.stdout.strip() == f"OpenGrep partial-parse pin matches scan scope ({expected_count} {noun})."
    assert not result.stderr
    assert target in invocations.read_text(encoding="utf-8")


def test_review_pattern_targeted_scan_rejects_a_new_partial_parse(tmp_path: Path) -> None:
    target = _UNPINNED_PARTIAL_PATH
    stub, _invocations = _write_opengrep_stub(tmp_path, {target})

    result = subprocess.run(
        _SCAN_ARGV + [target],
        check=False,
        capture_output=True,
        text=True,
        env=os.environ | {"OPENGREP_BIN": str(stub)},
    )

    assert result.returncode != 0
    assert result.stdout == ""
    assert result.stderr.splitlines() == [
        "OpenGrep partial parsing changed. Inspect kb #1718 and update the pin by hand.",
        "New partially analysed files:",
        f"  {target}",
    ]


def test_review_pattern_scan_renders_findings_from_one_json_scan(tmp_path: Path) -> None:
    message = "Keep this finding text intact: punctuation!"
    stub, invocations = _write_opengrep_stub(
        tmp_path,
        _EXPECTED_PARTIAL_PATHS,
        results=[
            {
                "path": "review-patterns.py",
                "start": {"line": 17},
                "check_id": "nso-test-rule",
                "extra": {"message": message},
            }
        ],
        exit_code=1,
    )

    result = subprocess.run(
        _SCAN_ARGV,
        check=False,
        capture_output=True,
        text=True,
        env=os.environ | {"OPENGREP_BIN": str(stub)},
    )

    assert result.returncode == 1
    assert f"review-patterns.py:17  nso-test-rule  {message}" in result.stdout
    calls = invocations.read_text(encoding="utf-8").splitlines()
    assert len(calls) == 1
    assert "--json" in calls[0]


def test_the_scan_fails_when_opengrep_drops_a_malformed_rule(tmp_path: Path):
    """A rule OpenGrep cannot parse is reported here and nowhere else.

    OpenGrep drops the rule, scans with the rest and still exits 0, so before this the gate
    went green with the guard silently disabled. Measured for real: a `pattern-not-inside`
    holding a bare `except` clause took `nso-api-error-raw-exception-renderer` out of a scan
    that reported success.
    """
    stub, _invocations = _write_opengrep_stub(
        tmp_path,
        _EXPECTED_PARTIAL_PATHS,
        errors=[{"type": "Rule parse error", "message": "Invalid pattern for Python"}],
    )

    result = subprocess.run(
        _SCAN_ARGV,
        check=False,
        capture_output=True,
        text=True,
        env=os.environ | {"OPENGREP_BIN": str(stub)},
    )

    assert result.returncode == 1, "a dropped rule must fail the scan, not pass it"
    assert "Rule parse error" in result.stderr


def _is_overload(node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) -> bool:
    return any(
        (isinstance(decorator, ast.Name) and decorator.id == "overload")
        or (isinstance(decorator, ast.Attribute) and decorator.attr == "overload")
        for decorator in node.decorator_list
    )


def _assigned_names(target: ast.expr) -> list[str]:
    if isinstance(target, ast.Name):
        return [target.id]
    if isinstance(target, ast.Starred):
        return _assigned_names(target.value)
    if isinstance(target, (ast.Tuple, ast.List)):
        return [name for element in target.elts for name in _assigned_names(element)]
    return []


def _redefined_top_level_lines(source: str) -> list[int]:
    """The lines that bind a top-level name the module already bound."""
    redefined: list[int] = []
    defined: dict[str, int] = {}
    package_roots: set[str] = set()  # names whose current binding is an unaliased `import root...`
    for node in ast.parse(source).body:
        bindings: list[tuple[str, bool]] = []  # (name, bound by an unaliased `import root...`)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if _is_overload(node):  # typing.overload declares the same name on purpose
                continue
            bindings = [(node.name, False)]
        elif isinstance(node, ast.Import):
            bindings = [
                (alias.asname or alias.name.split(".", maxsplit=1)[0], alias.asname is None) for alias in node.names
            ]
        elif isinstance(node, ast.ImportFrom) and node.module != "__future__":
            bindings = [(alias.asname or alias.name, False) for alias in node.names if alias.name != "*"]
        elif isinstance(node, ast.Assign):
            bindings = [(name, False) for target in node.targets for name in _assigned_names(target)]
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            bindings = [(node.target.id, False)]
        for name, is_root in bindings:
            if name in defined and not (is_root and name in package_roots):
                redefined.append(node.lineno)
            defined[name] = node.lineno
            if is_root:
                package_roots.add(name)
            else:
                package_roots.discard(name)
    return redefined


def test_no_module_defines_a_TOP_LEVEL_name_twice() -> None:
    """A shadowed definition binds the later one, so edits to the earlier have no effect.

    ruff's F811 cannot see this: it reports a redefinition of an UNUSED name, and a helper
    that the module calls between the two definitions is used. test_secret_discipline.py
    carried two `_assertion_comparisons`, and the security rule ran the copy nobody edited.
    """
    duplicates = [
        f"{path.relative_to(ROOT)}:{lineno}"
        for path in sorted((*ROOT.glob("tests/**/*.py"), *ROOT.glob("nso_adapter/**/*.py")))
        for lineno in _redefined_top_level_lines(path.read_text(encoding="utf-8"))
    ]

    assert duplicates == []


def test_the_redefinition_rule_reads_every_binding_form_and_spares_an_overload() -> None:
    """An annotated constant shadows exactly like a plain one; an overload does not shadow."""
    function = "def f():\n    pass\n\n\ndef f():\n    pass\n"
    plain_constant = "X = 1\nX = 2\n"
    annotated_constant = "from typing import Final\n\nX: Final = 1\nX: Final = 2\n"
    overload = (
        "from typing import overload\n\n\n@overload\ndef f(x: int) -> int: ...\n\n\n"
        "@overload\ndef f(x: str) -> str: ...\n\n\ndef f(x):\n    return x\n"
    )
    nested = "def outer():\n    def g():\n        pass\n\n    def g():\n        pass\n"

    assert _redefined_top_level_lines(function) == [5]
    assert _redefined_top_level_lines(plain_constant) == [2]
    assert _redefined_top_level_lines(annotated_constant) == [4]
    assert _redefined_top_level_lines(overload) == []
    assert _redefined_top_level_lines(nested) == [], "a local rebinding is not a shadowed module name"


def test_the_redefinition_rule_tracks_import_bindings() -> None:
    direct_import = "import pkg.module\npkg = 1\n"
    aliased_import = "import pkg.module as alias\nalias = 1\n"
    from_import = "from pkg import name\nname = 1\n"
    aliased_from_import = "from pkg import name as alias\nalias = 1\n"
    future_import = "from __future__ import annotations\nannotations = 1\n"
    wildcard_import = "from pkg import *\nstar = 1\n"
    same_package = "import os\nimport os.path\nimport xml.etree.ElementTree\nimport xml.dom\n"
    package_after_value = "os = 1\nimport os.path\n"
    package_after_alias = "import pkg as os\nimport os.path\n"
    alias_then_package = "import pkg as os, os.path\n"

    assert _redefined_top_level_lines(direct_import) == [2]
    assert _redefined_top_level_lines(aliased_import) == [2]
    assert _redefined_top_level_lines(from_import) == [2]
    assert _redefined_top_level_lines(aliased_from_import) == [2]
    assert _redefined_top_level_lines(future_import) == []
    assert _redefined_top_level_lines(wildcard_import) == []
    assert _redefined_top_level_lines(same_package) == [], "each import binds the same package module"
    assert _redefined_top_level_lines(package_after_value) == [2]
    assert _redefined_top_level_lines(package_after_alias) == [2]
    assert _redefined_top_level_lines(alias_then_package) == [1]


def test_the_redefinition_rule_tracks_destructured_bindings() -> None:
    source = "first, [second, *rest] = values\nfirst = other\nsecond = other\nrest = other\n"
    assert _redefined_top_level_lines(source) == [2, 3, 4]


def test_the_redefinition_rule_ignores_bindings_inside_subscript_targets() -> None:
    source = "first = 1\nitems = {}\nvalues = [2]\nitems[tuple(first for first in values)] = 3\n"
    assert _redefined_top_level_lines(source) == []


def test_diagnostic_identifier_rule_coverage_is_documented() -> None:
    rules = yaml.safe_load((ROOT / ".opengrep" / "nso-rules.yaml").read_text(encoding="utf-8"))["rules"]
    rule = next(rule for rule in rules if rule["id"] == "nso-diagnostic-raw-identifier")
    readme = (ROOT / ".opengrep" / "README.md").read_text(encoding="utf-8")
    coverage = readme.split("`nso-diagnostic-raw-identifier` rejects", 1)[1].split("\n\n", 1)[0]

    for path in rule["paths"]["include"]:
        assert f"`{path}`" in coverage, f"missing documented path: {path}"
    for field in ("device_name", "device", "nso_device", "lag_name", "stream", "stream_url", "url"):
        assert f"`{field}`" in coverage, f"missing documented field: {field}"


def test_ruff_rejects_relative_imports_in_the_package():
    # OpenGrep does not resolve relative imports, so a relative alias would bypass the resolved-name guards.
    snippet = "from ..store.models import DeploymentGeneration\n\nDeploymentGeneration()\n"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "ruff",
            "check",
            "--no-cache",
            "--output-format",
            "concise",
            "--stdin-filename",
            str(ROOT / "nso_adapter" / "core" / "rogue.py"),
            "-",
        ],
        input=snippet,
        capture_output=True,
        text=True,
        cwd=ROOT,
        check=False,
    )
    assert "TID252" in result.stdout, result.stdout + result.stderr
