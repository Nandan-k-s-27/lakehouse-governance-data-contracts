"""Grants, tags and policies: who may read a table, and what they see.

Follows the documented Unity Catalog rules. Where a rule is unclear or not supported here, access is
refused, so that a gap in this stand-in shows up as a failing test and not as a passing one.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp
from sqlglot.optimizer.simplify import simplify

EVERYONE = "account users"
OWNER = "governance_pipeline"  # deploys everything, so it owns everything
NAME = r"[\w.`]+"


class LakeError(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code


@dataclass(frozen=True)
class Function:
    parameters: tuple[tuple[str, str], ...]
    returns: str
    body: exp.Expression


@dataclass(frozen=True)
class Policy:
    name: str
    scope: str
    kind: str  # MASK or FILTER
    function: str
    to: frozenset[str]
    exempt: frozenset[str]
    matches: tuple[tuple[str, exp.Expression], ...]
    target: str | None
    arguments: tuple[str, ...]


@dataclass(frozen=True)
class Attachment:
    """A filter or mask set on one table with ALTER TABLE. It applies to everybody."""

    function: str
    columns: tuple[str, ...]
    constants: tuple[str, ...] = ()


@dataclass
class Access:
    row_filter: exp.Expression | None = None
    masks: dict[str, exp.Expression] = field(default_factory=dict)

    @property
    def is_restricted(self) -> bool:
        return bool(self.row_filter or self.masks)


def _norm(name: str) -> str:
    return name.replace("`", "").lower()


def _split_top_level(text: str, sep: str = ",") -> list[str]:
    """Split on `sep` outside parentheses and single-quoted string literals."""
    parts, start, depth, quote = [], 0, 0, False
    index = 0
    while index < len(text):
        char = text[index]
        if quote:
            if char == "\\" and index + 1 < len(text):
                index += 2
                continue
            if char == "'":
                if index + 1 < len(text) and text[index + 1] == "'":
                    index += 2
                    continue
                quote = False
        elif char == "'":
            quote = True
        elif char == "(":
            depth += 1
        elif char == ")" and depth > 0:
            depth -= 1
        elif char == sep and depth == 0:
            parts.append(text[start:index])
            start = index + 1
        index += 1
    parts.append(text[start:])
    return parts


def _principals(text: str | None) -> frozenset[str]:
    return frozenset(p.strip().strip("`'") for p in (text or "").split(",") if p.strip())


def _resolve_case(expression: exp.Expression) -> exp.Expression:
    """Drop the branches of a CASE whose conditions are already known to be true or false."""
    if not isinstance(expression, exp.Case) or expression.this:
        return expression
    open_branches = []
    for branch in expression.args["ifs"]:
        if branch.this == exp.true() and not open_branches:
            return branch.args["true"]
        if branch.this != exp.false():
            open_branches.append(branch)
    if not open_branches:
        return expression.args.get("default") or exp.null()
    return exp.Case(ifs=open_branches, default=expression.args.get("default"))


class Policies:
    def __init__(self) -> None:
        self.tag_values: dict[str, set[str]] = {}
        self.column_tags: dict[tuple[str, str], dict[str, str]] = {}
        self.functions: dict[str, Function] = {}
        self.policies: dict[tuple[str, str], Policy] = {}
        self.grants: set[tuple[str, str, str]] = set()  # principal, privilege, securable
        self.filters: dict[str, Attachment] = {}
        self.masks: dict[tuple[str, str], Attachment] = {}
        self._version = 0
        self._access_cache: dict[tuple[str, tuple[tuple[str, str], ...], frozenset[str], int], Access] = {}

    def has_table_policy(self, table: str) -> bool:
        key = _norm(table)
        return key in self.filters or any(t == key for t, _ in self.masks)

    # ------------------------------------------------------------ statements

    def execute(self, sql: str) -> bool:
        """Apply a governance statement. False means it is some other kind of statement."""
        for pattern, handler in self._handlers():
            if match := re.fullmatch(pattern, sql, re.IGNORECASE | re.DOTALL):
                handler(**match.groupdict())
                self._version += 1
                self._access_cache.clear()
                return True
        if re.match(
            r"(CREATE|DROP|ALTER)\s+(OR\s+REPLACE\s+)?(POLICY|GOVERNED|FUNCTION)|GRANT|REVOKE", sql, re.IGNORECASE
        ):
            raise LakeError("PARSE_SYNTAX_ERROR", f"Not understood by the local stand-in: {sql[:80]}")
        return False

    def _handlers(self):
        quoted = r"'(?:\\.|''|[^'\\])*'"
        policy = (
            rf"CREATE\s+(?P<replace>OR\s+REPLACE\s+)?POLICY\s+(?P<name>\w+)\s+ON\s+(CATALOG|SCHEMA|TABLE)\s+(?P<scope>{NAME})\s+"
            rf"(COMMENT\s+{quoted}\s+)?(?P<kind>COLUMN\s+MASK|ROW\s+FILTER)\s+(?P<function>{NAME})\s+"
            r"TO\s+(?P<to>.+?)(\s+EXCEPT\s+(?P<exempt>.+?))?\s+FOR\s+TABLES\s+MATCH\s+COLUMNS\s+(?P<matches>.+?)"
            r"(\s+ON\s+COLUMN\s+(?P<target>\w+))?(\s+USING\s+COLUMNS\s*\((?P<arguments>[^)]*)\))?"
        )
        return [
            (rf"CREATE\s+GOVERNED\s+TAG\s+(?P<tag>\w+)(\s+DESCRIPTION\s+{quoted})?\s+VALUES\s*\((?P<values>.*)\)", self._tag),
            (r"DROP\s+GOVERNED\s+TAG\s+(?P<if_exists>IF\s+EXISTS\s+)?(?P<tag>\w+)", self._drop_tag),
            (rf"ALTER\s+TABLE\s+(?P<table>{NAME})\s+ALTER\s+COLUMN\s+(?P<column>\w+)\s+SET\s+TAGS\s*\((?P<tags>.*)\)", self._set_tags),
            (policy, self._policy),
            (rf"DROP\s+POLICY\s+(?P<name>\w+)\s+ON\s+(CATALOG|SCHEMA|TABLE)\s+(?P<scope>{NAME})", self._drop_policy),
            (rf"GRANT\s+(?P<privileges>.+?)\s+ON\s+(CATALOG|SCHEMA|TABLE|VOLUME)\s+(?P<securable>{NAME})\s+TO\s+(?P<principal>.+)", self._grant),
            (rf"REVOKE\s+(?P<privileges>.+?)\s+ON\s+(CATALOG|SCHEMA|TABLE|VOLUME)\s+(?P<securable>{NAME})\s+FROM\s+(?P<principal>.+)", self._revoke),
            (rf"CREATE\s+OR\s+REPLACE\s+FUNCTION\s+(?P<name>{NAME})\s*\((?P<parameters>(?:[^()]+|\([^()]*\))*)\)\s+RETURNS\s+(?P<returns>\w+(?:\([^)]*\))?)\s+RETURN\s+(?P<body>.+)", self._function),
            (rf"ALTER\s+TABLE\s+(?P<table>{NAME})\s+SET\s+ROW\s+FILTER\s+(?P<function>{NAME})\s+ON\s*\((?P<columns>[^)]*)\)", self._attach_filter),
            (rf"ALTER\s+TABLE\s+(?P<table>{NAME})\s+ALTER\s+COLUMN\s+(?P<column>\w+)\s+SET\s+MASK\s+(?P<function>{NAME})(\s+USING\s+COLUMNS\s*\((?P<constants>[^)]*)\))?", self._attach_mask),
        ]  # fmt: skip

    def _tag(self, tag: str, values: str) -> None:
        if tag in self.tag_values:
            raise LakeError("ALREADY_EXISTS", f"Governed tag {tag}")
        self.tag_values[tag] = set(re.findall(r"'([^']*)'", values))

    def _drop_tag(self, if_exists: str | None, tag: str) -> None:
        if tag not in self.tag_values:
            if if_exists:
                return
            raise LakeError("TAG_NOT_FOUND", f"Governed tag {tag}")
        del self.tag_values[tag]

    def _set_tags(self, table: str, column: str, tags: str) -> None:
        table_key = _norm(table)
        for tag, value in re.findall(r"'([^']*)'\s*=\s*'([^']*)'", tags):
            if tag in self.tag_values and value not in self.tag_values[tag]:
                raise LakeError("INVALID_TAG_VALUE", f"{value} is not allowed for {tag}")
            self.column_tags.setdefault((table_key, column), {})[tag] = value

    def _policy(self, replace, name, scope, kind, function, to, exempt, matches, target, arguments) -> None:
        scope_key, name_key, func_key = _norm(scope), name.lower(), _norm(function)
        if (scope_key, name_key) in self.policies and not replace:
            raise LakeError("POLICY_ALREADY_EXISTS", name)
        if func_key not in self.functions:
            raise LakeError("ROUTINE_NOT_FOUND", function)
        conditions = []
        for part in _split_top_level(matches):
            part = part.strip()
            if not part:
                continue
            condition, _, alias = part.rpartition(" ")
            if not condition:
                raise LakeError("PARSE_SYNTAX_ERROR", f"Missing alias in MATCH COLUMNS: {part}")
            conditions.append((alias, sqlglot.parse_one(re.sub(r"\s+AS$", "", condition, flags=re.IGNORECASE))))
        self.policies[scope_key, name_key] = Policy(
            name,
            scope_key,
            "MASK" if "MASK" in kind.upper() else "FILTER",
            func_key,
            _principals(to),
            _principals(exempt),
            tuple(conditions),
            target,
            tuple(a.strip() for a in (arguments or "").split(",") if a.strip()),
        )

    def _drop_policy(self, name: str, scope: str) -> None:
        key = (_norm(scope), name.lower())
        if key not in self.policies:
            raise LakeError("POLICY_NOT_FOUND", name)
        del self.policies[key]

    def _grant(self, privileges: str, securable: str, principal: str) -> None:
        securable_key = _norm(securable)
        for target in _principals(principal):
            for privilege in privileges.split(","):
                self.grants.add((target, " ".join(privilege.upper().split()), securable_key))

    def _revoke(self, privileges: str, securable: str, principal: str) -> None:
        securable_key = _norm(securable)
        for target in _principals(principal):
            for privilege in privileges.split(","):
                self.grants.discard((target, " ".join(privilege.upper().split()), securable_key))

    def _function(self, name: str, parameters: str, returns: str, body: str) -> None:
        pairs = tuple(tuple(p.strip().split(maxsplit=1)) for p in _split_top_level(parameters) if p.strip())
        self.functions[_norm(name)] = Function(pairs, returns, sqlglot.parse_one(body, read="databricks"))

    def _attach_filter(self, table: str, function: str, columns: str) -> None:
        func_key = _norm(function)
        self._must_exist(func_key)
        self.filters[_norm(table)] = Attachment(func_key, tuple(c.strip() for c in columns.split(",")))

    def _attach_mask(self, table: str, column: str, function: str, constants: str | None) -> None:
        func_key = _norm(function)
        self._must_exist(func_key)
        extra = tuple(c.strip() for c in (constants or "").split(",") if c.strip())
        self.masks[_norm(table), column] = Attachment(func_key, (column,), extra)

    def _must_exist(self, function: str) -> None:
        if _norm(function) not in self.functions:
            raise LakeError("ROUTINE_NOT_FOUND", function)

    # ------------------------------------------------------------ decisions

    def require(self, groups: frozenset[str], privilege: str, table: str) -> None:
        """Grants are inherited from schema and catalog, and USE is needed on both parents.

        Owners need no grants. They are not exempt from policies, which is why policies name them.
        """
        if OWNER in groups:
            return
        table_key = _norm(table)
        catalog, schema, _ = table_key.split(".")
        parents = [catalog, f"{catalog}.{schema}"]
        needed = [("USE CATALOG", parents[:1]), ("USE SCHEMA", parents), (privilege, [*parents, table_key])]
        for wanted, places in needed:
            if not any((g, wanted, place) in self.grants for g in groups | {EVERYONE} for place in places):
                raise LakeError("INSUFFICIENT_PERMISSIONS", f"Needs {wanted} for {table}")

    def access(self, table: str, columns: dict[str, str], groups: frozenset[str]) -> Access:
        """The filter and masks for one table and one caller, as Databricks SQL expressions."""
        table_key = _norm(table)
        cache_key = (table_key, tuple(columns.items()), groups, self._version)
        if cached := self._access_cache.get(cache_key):
            return cached
        result = Access()
        found: dict[str | None, set[tuple[str, tuple[str, ...]]]] = {}
        for policy in self.policies.values():
            if self._applies(policy, table_key, groups):
                self._match(policy, table_key, columns, found)
        if table_key in self.filters:
            attached = self.filters[table_key]
            found.setdefault(None, set()).add((attached.function, attached.columns))
        for (masked_table, column), attached in self.masks.items():
            if masked_table == table_key:
                found.setdefault(column, set()).add((attached.function, (*attached.columns, *attached.constants)))
        for column, calls in found.items():
            if len(calls) > 1:
                what = f"column {column}" if column else "rows"
                raise LakeError("MULTIPLE_POLICIES", f"More than one policy applies to {what} of {table}")
            function, arguments = next(iter(calls))
            expression = self._inline(function, arguments, columns, groups)
            # A function that checks the caller may turn out to change nothing for this one.
            if column is None and expression != exp.true():
                result.row_filter = expression
            elif column is not None and expression != exp.column(column, quoted=True):
                result.masks[column] = exp.cast(expression, columns[column], dialect="databricks")
        self._access_cache[cache_key] = result
        return result

    @staticmethod
    def _applies(policy: Policy, table: str, groups: frozenset[str]) -> bool:
        in_scope = table == policy.scope or table.startswith(policy.scope + ".")
        everyone = groups | {EVERYONE}
        return in_scope and bool(policy.to & everyone) and not policy.exempt & everyone

    def _match(self, policy: Policy, table: str, columns: dict[str, str], found: dict) -> None:
        aliases = {
            alias: [c for c in columns if self._has_tags(condition, self.column_tags.get((table, c), {}))]
            for alias, condition in policy.matches
        }
        # A policy whose columns are not all present does not apply at all. That is the documented rule.
        if not all(aliases.values()):
            return
        targets = aliases[policy.target] if policy.kind == "MASK" else [None]
        for target in targets:
            arguments = [target] if target else []
            for argument in policy.arguments:
                if argument in aliases and len(aliases[argument]) > 1:
                    raise LakeError("AMBIGUOUS_COLUMN", f"{policy.name} matches several columns of {table}")
                arguments.append(aliases[argument][0] if argument in aliases else argument)
            found.setdefault(target, set()).add((policy.function, tuple(arguments)))

    def _has_tags(self, condition: exp.Expression, tags: dict[str, str]) -> bool:
        if isinstance(condition, exp.Paren):
            return self._has_tags(condition.this, tags)
        if isinstance(condition, exp.Not):
            return not self._has_tags(condition.this, tags)
        if isinstance(condition, exp.And):
            return self._has_tags(condition.left, tags) and self._has_tags(condition.right, tags)
        if isinstance(condition, exp.Or):
            return self._has_tags(condition.left, tags) or self._has_tags(condition.right, tags)
        if isinstance(condition, exp.Anonymous):
            arguments = [a.name for a in condition.expressions]
            if condition.name.lower() == "has_tag":
                return arguments[0] in tags
            if condition.name.lower() == "has_tag_value":
                return tags.get(arguments[0]) == arguments[1]
        raise LakeError("UC_INVALID_POLICY_CONDITION", condition.sql())

    def _inline(
        self, name: str, arguments: tuple[str, ...], columns: dict[str, str], groups: frozenset[str]
    ) -> exp.Expression:
        function = self.functions[name]
        if len(arguments) != len(function.parameters):
            raise LakeError("WRONG_NUM_ARGS", name)
        values = {
            parameter: exp.column(argument, quoted=True)
            if argument in columns
            else sqlglot.parse_one(argument, read="databricks")
            for (parameter, _), argument in zip(function.parameters, arguments, strict=True)
        }

        def replace(node: exp.Expression) -> exp.Expression:
            if isinstance(node, exp.Column) and node.name in values:
                return values[node.name].copy()
            if isinstance(node, exp.Anonymous) and node.name.lower() == "is_account_group_member":
                return exp.true() if node.expressions[0].name in groups else exp.false()
            return node

        body = exp.paren(function.body.copy().transform(replace))
        return _resolve_case(simplify(body, dialect="databricks").unnest())
