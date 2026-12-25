"""Runs the CI gate in a throwaway git repository, with the changes a pull request might contain."""

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

from tests.conftest import CONTRACT, ROOT

ORIGINAL = CONTRACT.read_text(encoding="utf-8")
OPTIONAL = """      - name: channel
        logicalType: string
        required: false

slaProperties:"""
NEXT_MINOR = ("version: 1.1.0", "version: 1.2.0")


def _load_gate_module():
    spec = importlib.util.spec_from_file_location("contract_gate", ROOT / "scripts" / "contract_gate.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def edit(*changes: tuple[str, str]) -> str:
    text = ORIGINAL
    for old, new in changes:
        assert text.count(old) == 1, old
        text = text.replace(old, new)
    return text


def _init_repo(tmp_path: Path, files: dict[str, str]) -> None:
    def git(*args):
        identity = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "core.autocrlf=false"]
        subprocess.run(["git", *identity, *args], cwd=tmp_path, check=True, capture_output=True)

    for rel, text in files.items():
        target = tmp_path / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8", newline="\n")
    git("init", "-b", "main")
    git("add", ".")
    git("commit", "-m", "published")


@pytest.fixture
def gate(tmp_path):
    _init_repo(tmp_path, {"contracts/orders.odcs.yaml": ORIGINAL})
    folder = tmp_path / "contracts"
    path = folder / "orders.odcs.yaml"

    def run(text: str | None, name: str = "orders.odcs.yaml"):
        if text is None:
            path.unlink()
        else:
            (folder / name).write_text(text, encoding="utf-8", newline="\n")
        command = [sys.executable, str(ROOT / "scripts" / "contract_gate.py"), "main"]
        return subprocess.run(command, cwd=tmp_path, capture_output=True, text=True, encoding="utf-8")

    return run


@pytest.mark.cli
def test_new_optional_column_is_allowed(gate):
    result = gate(
        edit(NEXT_MINOR, ("slaProperties:", OPTIONAL.lstrip())).replace("\n- name: channel", "\n      - name: channel")
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.cli
def test_renamed_column_is_blocked(gate):
    result = gate(edit(NEXT_MINOR, ("name: city", "name: town")))
    assert result.returncode == 1 and "breaking change" in result.stdout


@pytest.mark.cli
def test_changed_type_is_blocked(gate):
    changed = edit(
        NEXT_MINOR,
        (
            "        logicalType: number\n        physicalType: DECIMAL(12,2)\n",
            "        logicalType: string\n",
        ),
        (
            "        logicalTypeOptions:\n          minimum: 0\n          maximum: 9999999999.99\n",
            "",
        ),
    )
    result = gate(changed)
    assert result.returncode == 1 and "breaking change" in result.stdout


@pytest.mark.cli
def test_removed_contract_is_blocked(gate):
    result = gate(None)
    assert result.returncode == 1 and "removed or renamed" in result.stdout


@pytest.mark.cli
def test_output_survives_a_console_that_is_not_utf8(gate, monkeypatch):
    monkeypatch.setenv("PYTHONIOENCODING", "cp1252")
    result = gate(edit(NEXT_MINOR))
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.cli
def test_change_without_a_new_version_is_blocked(gate):
    result = gate(edit(("Delivery city in English.", "Delivery city.")))
    assert result.returncode == 1 and "without a new version number" in result.stdout


@pytest.mark.cli
def test_v2_beside_v1_is_allowed(gate):
    v2 = edit(("version: 1.1.0", "version: 2.0.0"), ("name: city", "name: town"))
    result = gate(v2, name="orders.v2.odcs.yaml")
    assert result.returncode == 0, result.stdout + result.stderr


def test_offline_version_downgrade_is_blocked(tmp_path, monkeypatch):
    contract_gate = _load_gate_module()
    _init_repo(tmp_path, {"contracts/orders.odcs.yaml": edit(("version: 1.1.0", "version: 1.10.0"))})
    (tmp_path / "contracts" / "orders.odcs.yaml").write_text(
        edit(("version: 1.1.0", "version: 0.9.0")), encoding="utf-8", newline="\n"
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(contract_gate, "tool", lambda *args, **kwargs: True)
    problems = contract_gate.check("main")
    assert any("version downgraded (1.10.0 -> 0.9.0)" in p for p in problems), problems


def test_offline_float_version_is_blocked(tmp_path, monkeypatch):
    contract_gate = _load_gate_module()
    _init_repo(tmp_path, {"contracts/orders.odcs.yaml": edit(("version: 1.1.0", "version: 1.9"))})
    (tmp_path / "contracts" / "orders.odcs.yaml").write_text(
        edit(("version: 1.1.0", "version: 1.10")), encoding="utf-8", newline="\n"
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(contract_gate, "tool", lambda *args, **kwargs: True)
    problems = contract_gate.check("main")
    assert any("non-string version" in p for p in problems), problems


def test_offline_missing_version_is_blocked(tmp_path, monkeypatch):
    contract_gate = _load_gate_module()
    _init_repo(tmp_path, {"contracts/orders.odcs.yaml": ORIGINAL})
    (tmp_path / "contracts" / "orders.odcs.yaml").write_text(
        edit(("version: 1.1.0\n", "")), encoding="utf-8", newline="\n"
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(contract_gate, "tool", lambda *args, **kwargs: True)
    problems = contract_gate.check("main")
    assert any("missing or non-string version" in p for p in problems), problems


def test_offline_odcs_yml_is_checked(tmp_path, monkeypatch):
    contract_gate = _load_gate_module()
    _init_repo(tmp_path, {"contracts/orders.odcs.yml": ORIGINAL})
    (tmp_path / "contracts" / "orders.odcs.yml").unlink()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(contract_gate, "tool", lambda *args, **kwargs: True)
    problems = contract_gate.check("main")
    assert problems == ["contracts/orders.odcs.yml: a published contract was removed or renamed"]


def test_offline_non_ascii_contract_path(tmp_path, monkeypatch):
    contract_gate = _load_gate_module()
    rel = "contracts/caf\u00e9.odcs.yaml"
    _init_repo(tmp_path, {rel: ORIGINAL})
    (tmp_path / rel).unlink()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(contract_gate, "tool", lambda *args, **kwargs: True)
    problems = contract_gate.check("main")
    assert problems == [f"{rel}: a published contract was removed or renamed"]


def test_offline_tool_invocation_error_is_distinct(tmp_path, monkeypatch):
    contract_gate = _load_gate_module()
    _init_repo(tmp_path, {"contracts/orders.odcs.yaml": ORIGINAL})
    (tmp_path / "contracts" / "new.odcs.yaml").write_text(ORIGINAL, encoding="utf-8", newline="\n")
    monkeypatch.chdir(tmp_path)
    real_run = subprocess.run

    def fake_run(cmd, *args, **kwargs):
        if cmd[:1] == ["uvx"]:
            return subprocess.CompletedProcess(
                cmd, 1, stdout="", stderr="error: failed to open file .lock: Access is denied (os error 5)"
            )
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(contract_gate.subprocess, "run", fake_run)
    problems = contract_gate.check("main")
    assert problems and all("tool failed" in p for p in problems), problems
    assert not any("not a valid contract" in p or "breaking change" in p for p in problems)

    def missing_tool(cmd, *args, **kwargs):
        if cmd[:1] == ["uvx"]:
            raise FileNotFoundError("uvx")
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(contract_gate.subprocess, "run", missing_tool)
    problems = contract_gate.check("main")
    assert problems and all("tool failed" in p for p in problems), problems


def test_offline_symlink_contract_is_rejected(tmp_path, monkeypatch):
    contract_gate = _load_gate_module()
    _init_repo(tmp_path, {"contracts/orders.odcs.yaml": ORIGINAL})
    link = tmp_path / "contracts" / "alias.odcs.yaml"
    link.write_text(ORIGINAL, encoding="utf-8", newline="\n")
    orig_is_symlink = Path.is_symlink
    monkeypatch.setattr(Path, "is_symlink", lambda self: True if self == link else orig_is_symlink(self))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(contract_gate, "tool", lambda *args, **kwargs: True)
    problems = contract_gate.check("main")
    assert problems == ["contracts/alias.odcs.yaml: symlink contracts are not allowed"]


def test_offline_runtime_contract_load_catches_unsupported_type(tmp_path, monkeypatch):
    contract_gate = _load_gate_module()
    _init_repo(tmp_path, {"contracts/orders.odcs.yaml": ORIGINAL})
    bad = edit(
        NEXT_MINOR,
        (
            "      - name: city\n        logicalType: string\n",
            "      - name: city\n        logicalType: array\n",
        ),
    )
    (tmp_path / "contracts" / "orders.odcs.yaml").write_text(bad, encoding="utf-8", newline="\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(contract_gate, "tool", lambda *args, **kwargs: True)
    problems = contract_gate.check("main")
    assert any("runtime contract check failed" in p and "array" in p for p in problems), problems
