"""Blocks a pull request that would break people who read a published contract.

    python scripts/contract_gate.py origin/main

For each contract on the base branch: removing it fails, a breaking change fails, and any change needs a
new version number. New contracts only have to be valid.
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

TOOL = ["uvx", "--from", "datacontract-cli==1.3.1", "datacontract"]


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True, encoding="utf-8").stdout


def tool(*args: str) -> bool:
    print(f"\n$ datacontract {' '.join(args)}", flush=True)
    return subprocess.run([*TOOL, *args]).returncode == 0


def check(base: str) -> list[str]:
    published = [p for p in git("ls-tree", "-r", "--name-only", base, "contracts/").splitlines() if _is_contract(p)]
    current = [p.as_posix() for p in sorted(Path("contracts").rglob("*.yaml")) if _is_contract(p.as_posix())]
    problems = [f"{path}: a published contract was removed or renamed" for path in published if path not in current]
    for path in current:
        if path not in published:
            if not tool("lint", path):
                problems.append(f"{path}: not a valid contract")
            continue
        before = git("show", f"{base}:{path}")
        after = Path(path).read_text(encoding="utf-8")
        if before == after:
            continue
        if not tool("lint", path):
            problems.append(f"{path}: not a valid contract")
            continue
        with tempfile.TemporaryDirectory() as folder:
            old = Path(folder) / "published.yaml"
            old.write_text(before, encoding="utf-8")
            if not tool("breaking", str(old), path):
                problems.append(f"{path}: breaking change. Publish a v2 file beside it instead")
        if yaml.safe_load(before)["version"] == yaml.safe_load(after)["version"]:
            problems.append(f"{path}: changed without a new version number")
    return problems


def _is_contract(path: str) -> bool:
    return path.endswith(".odcs.yaml")


if __name__ == "__main__":
    found = check(sys.argv[1] if len(sys.argv) > 1 else "origin/main")
    for problem in found:
        print(f"::error::{problem}")
    print("\nContracts are safe to merge." if not found else f"\n{len(found)} problem(s).")
    sys.exit(bool(found))
