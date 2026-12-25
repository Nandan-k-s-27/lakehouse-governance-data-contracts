"""What each person must and must not see. Every check runs a query and asserts on the answer.

`run(user, sql)` returns rows as dictionaries, so the same checks work on a workspace and locally.
"""

from __future__ import annotations

from collections.abc import Callable

Run = Callable[[str, str], list[dict]]


def analyst_sees_only_the_south(run: Run) -> None:
    for table in (
        "silver.customers",
        "silver.orders",
        "silver.support_tickets",
        "gold.fact_orders",
        "gold.daily_sales",
    ):
        rows = run("south_analyst", f"SELECT DISTINCT region FROM ${{catalog}}.{table}")
        assert [r["region"] for r in rows] == ["SOUTH"], table


def _column(run: Run, table: str, column: str) -> list:
    rows = run(
        "south_analyst",
        f"SELECT {column} AS value FROM ${{catalog}}.{table} WHERE region = 'SOUTH' LIMIT 500",
    )
    assert rows, "An empty result would make the checks below pass for the wrong reason"
    return [r["value"] for r in rows]


def names_are_hidden(run: Run) -> None:
    assert set(_column(run, "silver.customers", "full_name")) == {"******"}


def addresses_are_hidden(run: Run) -> None:
    assert set(_column(run, "silver.customers", "address")) == {"******"}


def emails_show_only_the_ending(run: Run) -> None:
    for table, column in (("silver.customers", "email"), ("silver.orders", "customer_email")):
        assert all(v.startswith("******") and "@" not in v and len(v) == 10 for v in _column(run, table, column))


def phones_show_two_digits(run: Run) -> None:
    assert all(v.startswith("******") and len(v) == 8 for v in _column(run, "silver.customers", "phone"))


def birth_dates_are_hidden(run: Run) -> None:
    assert set(_column(run, "silver.customers", "birth_date")) == {None}


def ticket_text_is_hidden(run: Run) -> None:
    assert set(_column(run, "silver.support_tickets", "body")) == {"******"}


# The policy that each check depends on. test_every_policy_matters.py removes them one at a time.
CHECKS: dict[str, Callable[[Run], None]] = {
    "south_rows_only": analyst_sees_only_the_south,
    "mask_name": names_are_hidden,
    "mask_address": addresses_are_hidden,
    "mask_email": emails_show_only_the_ending,
    "mask_phone": phones_show_two_digits,
    "mask_birth_date": birth_dates_are_hidden,
    "mask_free_text": ticket_text_is_hidden,
}
