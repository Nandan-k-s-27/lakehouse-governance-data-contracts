"""Runs the CI gate in a throwaway git repository, with the changes a pull request might contain."""

import subprocess
import sys

import pytest

from tests.conftest import CONTRACT, ROOT

pytestmark = pytest.mark.cli
ORIGINAL = CONTRACT.read_text(encoding="utf-8")
OPTIONAL = """      - name: channel
        logicalType: string
        required: false

slaProperties:"""
V1_1 = ("version: 1.0.0", "version: 1.1.0")


def edit(*changes: tuple[str, str]) -> str:
    text = ORIGINAL
    for old, new in changes:
        assert text.count(old) == 1, old
        text = text.replace(old, new)
    return text


@pytest.fixture
def gate(tmp_path):
    def git(*args):
        identity = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "core.autocrlf=false"]
        subprocess.run(["git", *identity, *args], cwd=tmp_path, check=True, capture_output=True)

    folder = tmp_path / "contracts"
    folder.mkdir()
    path = folder / "orders.odcs.yaml"
    path.write_text(ORIGINAL, encoding="utf-8", newline="\n")
    git("init", "-b", "main")
    git("add", ".")
    git("commit", "-m", "published")

    def run(text: str | None, name: str = "orders.odcs.yaml"):
        if text is None:
            path.unlink()
        else:
            (folder / name).write_text(text, encoding="utf-8", newline="\n")
        command = [sys.executable, str(ROOT / "scripts" / "contract_gate.py"), "main"]
        return subprocess.run(command, cwd=tmp_path, capture_output=True, text=True, encoding="utf-8")

    return run


def test_new_optional_column_is_allowed(gate):
    result = gate(
        edit(V1_1, ("slaProperties:", OPTIONAL.lstrip())).replace("\n- name: channel", "\n      - name: channel")
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_renamed_column_is_blocked(gate):
    result = gate(edit(V1_1, ("name: city", "name: town")))
    assert result.returncode == 1 and "breaking change" in result.stdout


def test_changed_type_is_blocked(gate):
    changed = edit(
        V1_1,
        ("logicalType: number", "logicalType: string"),
        ("        logicalTypeOptions:\n          minimum: 0\n", ""),
    )
    result = gate(changed)
    assert result.returncode == 1 and "breaking change" in result.stdout


def test_removed_contract_is_blocked(gate):
    result = gate(None)
    assert result.returncode == 1 and "removed or renamed" in result.stdout


def test_change_without_a_new_version_is_blocked(gate):
    result = gate(edit(("Delivery city in English.", "Delivery city.")))
    assert result.returncode == 1 and "without a new version number" in result.stdout


def test_v2_beside_v1_is_allowed(gate):
    v2 = edit(("version: 1.0.0", "version: 2.0.0"), ("name: city", "name: town"))
    result = gate(v2, name="orders.v2.odcs.yaml")
    assert result.returncode == 0, result.stdout + result.stderr
