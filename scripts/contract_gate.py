"""Blocks a pull request that would break people who read a published contract.

    python scripts/contract_gate.py origin/main

For each contract on the base branch: removing it fails, a breaking change fails, and any change needs a
higher semantic version number. New contracts only have to be valid.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import yaml

try:
    from lakegov.contract import Contract, ContractError
except ImportError:
    Contract = None  # type: ignore[assignment,misc]
    ContractError = ValueError  # type: ignore[assignment,misc]

TOOL = ["uvx", "--from", "datacontract-cli==1.3.1", "datacontract"]
SEMVER_RE = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")
LAUNCHER_ERROR_RE = re.compile(
    r"(?im)(?:^error:\s*(?:failed to|unexpected|could not|unable to)|^caused by:|permission\s*denied|"
    r"access\s+is\s+denied|os\s+error\s+\d+|permissionerror|uv[x]?\b.*\b(?:lock|error|failed))"
)
_WARNED_NO_LAKEGOV = False


class ToolError(RuntimeError):
    """The datacontract tool could not be invoked or crashed before validating."""


def git(*args: str, cwd: Path | None = None) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    ).stdout


def repo_root() -> Path:
    return Path(git("rev-parse", "--show-toplevel").strip())


def resolve_base(base: str, cwd: Path) -> str:
    if not base or base.startswith("-"):
        raise ValueError(f"Invalid base ref: {base!r}")
    proc = subprocess.run(
        ["git", "merge-base", base, "HEAD"],
        cwd=cwd,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    return proc.stdout.strip() if proc.returncode == 0 and proc.stdout.strip() else base


def tool(*args: str, cwd: Path | None = None) -> bool:
    print(f"\n$ datacontract {' '.join(args)}", flush=True)
    try:
        proc = subprocess.run(
            [*TOOL, *args],
            cwd=cwd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
    except OSError as exc:
        raise ToolError(str(exc)) from exc
    if proc.stdout:
        print(proc.stdout, end="", flush=True)
    if proc.stderr:
        print(proc.stderr, end="", file=sys.stderr, flush=True)
    if proc.returncode == 0:
        return True
    if proc.returncode >= 2 or (not proc.stdout.strip() and LAUNCHER_ERROR_RE.search(proc.stderr)):
        detail = (proc.stderr.strip().splitlines() or [f"exit code {proc.returncode}"])[0]
        raise ToolError(f"exit {proc.returncode}: {detail}")
    return False


def _parse_version(document: Any, path: str) -> tuple[tuple[int, int, int] | None, str | None]:
    if not isinstance(document, dict):
        return None, f"{path}: contract YAML must be a mapping"
    version = document.get("version")
    if not isinstance(version, str):
        return None, f"{path}: missing or non-string version (quote it as major.minor.patch)"
    match = SEMVER_RE.fullmatch(version)
    if not match:
        return None, f"{path}: version {version!r} must be major.minor.patch"
    return (int(match.group(1)), int(match.group(2)), int(match.group(3))), None


def _check_runtime_contract(file_path: Path, rel: str, document: Any) -> str | None:
    global _WARNED_NO_LAKEGOV
    if Contract is None:
        if not _WARNED_NO_LAKEGOV:
            print("note: lakegov.contract is not importable; skipping runtime Contract.load check", file=sys.stderr)
            _WARNED_NO_LAKEGOV = True
        return None
    schemas = document.get("schema") if isinstance(document, dict) else None
    tables = (
        [s["name"] for s in schemas if isinstance(s, dict) and isinstance(s.get("name"), str)]
        if isinstance(schemas, list)
        else []
    )
    try:
        if not tables:
            Contract.load(file_path)
        else:
            for table in tables:
                Contract.load(file_path, table=table)
    except (ContractError, KeyError, TypeError, ValueError, yaml.YAMLError) as exc:
        return f"{rel}: runtime contract check failed: {exc}"
    return None


def _scan_current(root: Path) -> tuple[list[str], list[str]]:
    contracts_dir = root / "contracts"
    if not contracts_dir.exists():
        return [], []
    if contracts_dir.is_symlink():
        return [], ["contracts: symlink directory is not allowed"]
    current: list[str] = []
    problems: list[str] = []
    for entry in sorted(contracts_dir.rglob("*")):
        rel = entry.relative_to(root).as_posix()
        if not _is_contract(rel):
            continue
        if entry.is_symlink() or any(p.is_symlink() for p in entry.parents if p != root and root in p.parents):
            problems.append(f"{rel}: symlink contracts are not allowed")
            continue
        if entry.is_file():
            current.append(rel)
    return current, problems


def check(base: str) -> list[str]:
    root = repo_root()
    ref = resolve_base(base, root)
    raw_published = git(
        "-c", "core.quotePath=false", "ls-tree", "-r", "--name-only", "-z", ref, "--", "contracts/", cwd=root
    )
    published = [p for p in raw_published.split("\0") if p and _is_contract(p)]
    current, problems = _scan_current(root)
    problems += [f"{path}: a published contract was removed or renamed" for path in published if path not in current]
    for path in current:
        file_path = root / path
        after = file_path.read_text(encoding="utf-8")
        if path not in published:
            try:
                if not tool("lint", "--", path, cwd=root):
                    problems.append(f"{path}: not a valid contract")
                    continue
            except ToolError as exc:
                problems.append(f"{path}: tool failed: {exc}")
                continue
            try:
                after_doc = yaml.safe_load(after)
            except yaml.YAMLError as exc:
                problems.append(f"{path}: invalid YAML: {exc}")
                continue
            _, err = _parse_version(after_doc, path)
            if err:
                problems.append(err)
            elif runtime_err := _check_runtime_contract(file_path, path, after_doc):
                problems.append(runtime_err)
            continue
        before = git("show", f"{ref}:{path}", cwd=root)
        if before == after:
            continue
        try:
            if not tool("lint", "--", path, cwd=root):
                problems.append(f"{path}: not a valid contract")
                continue
        except ToolError as exc:
            problems.append(f"{path}: tool failed: {exc}")
            continue
        with tempfile.TemporaryDirectory() as folder:
            old = Path(folder) / "published.yaml"
            old.write_text(before, encoding="utf-8")
            try:
                if not tool("breaking", "--", str(old), path, cwd=root):
                    problems.append(f"{path}: breaking change. Publish a v2 file beside it instead")
            except ToolError as exc:
                problems.append(f"{path}: tool failed: {exc}")
                continue
        try:
            before_doc = yaml.safe_load(before)
            after_doc = yaml.safe_load(after)
        except yaml.YAMLError as exc:
            problems.append(f"{path}: invalid YAML: {exc}")
            continue
        old_ver, old_err = _parse_version(before_doc, path)
        new_ver, new_err = _parse_version(after_doc, path)
        if new_err:
            problems.append(new_err)
        elif old_err:
            problems.append(old_err)
        elif old_ver is not None and new_ver is not None:
            if new_ver == old_ver:
                problems.append(f"{path}: changed without a new version number")
            elif new_ver < old_ver:
                problems.append(
                    f"{path}: version downgraded ({'.'.join(map(str, old_ver))} -> {'.'.join(map(str, new_ver))})"
                )
        if runtime_err := _check_runtime_contract(file_path, path, after_doc):
            problems.append(runtime_err)
    return problems


def _is_contract(path: str) -> bool:
    return path.endswith((".odcs.yaml", ".odcs.yml"))


if __name__ == "__main__":
    # The tool draws boxes, which a redirected Windows console cannot encode by default.
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8", errors="replace")
    found = check(sys.argv[1] if len(sys.argv) > 1 else "origin/main")
    for problem in found:
        print(f"::error::{problem}")
    print("\nContracts are safe to merge." if not found else f"\n{len(found)} problem(s).")
    sys.exit(bool(found))
