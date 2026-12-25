# Changing the partner contract

| Change | What to do |
|---|---|
| Add an optional column, correct a description | Edit the file and raise the minor version |
| Rename or remove a column, change a type, tighten a rule | Publish `orders.v2.odcs.yaml` beside version 1 |

**Making a breaking change**

1. Add the v2 file. The gate only checks that a new file is valid.
2. Teach the pipeline to read both, and agree an end date with everyone who uses version 1.
3. After that date, remove version 1. The gate will refuse, which is intended: the contract owner merges it with
   an administrator's approval.

The gate is `scripts/contract_gate.py` (run locally as `uv run python scripts/contract_gate.py origin/main`).
Make `contract-gate` a required check on `main`.
