"""Writes landing files the way the source systems would. The same seed gives the same people."""

from __future__ import annotations

import json
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

CITIES = (
    "Bengaluru", "Chennai", "Hyderabad", "Kochi", "Delhi", "Jaipur", "Lucknow",
    "Kolkata", "Bhubaneswar", "Mumbai", "Pune", "Ahmedabad",
)  # fmt: skip
FIRST_CUSTOMER = 100_001

# How people write a phone number or an email in a message. The hard ones are kept on purpose: they show
# what pattern matching misses, and they are reported separately in docs/results.md.
PHONE_STYLES: dict[str, Callable[[str], str]] = {
    "+91 with a space": lambda p: f"+91 {p[:5]} {p[5:]}",
    "ten digits": lambda p: p,
    "leading zero": lambda p: f"0{p}",
    "hyphen": lambda p: f"{p[:5]}-{p[5:]}",
    "brackets": lambda p: f"(+91)-{p[:5]}-{p[5:]}",
    "spaced pairs": lambda p: " ".join(p[i : i + 2] for i in range(0, 10, 2)),
    "hard: words": lambda p: " ".join(
        ["zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine"][int(d)] for d in p
    ),
}
EMAIL_STYLES: dict[str, Callable[[str], str]] = {
    "plain": lambda e: e,
    "capitals": lambda e: e.upper(),
    "in brackets": lambda e: f"<{e}>",
    "hard: at and dot": lambda e: e.replace("@", " at ").replace(".com", " dot com"),
}
TICKETS = (
    "My parcel has not arrived. Please call me on {phone}.",
    "Refund not received for my last order, write to {email} please",
    "The box was open when it came. {phone} is my number, {email} is my mail.",
    "Wrong size delivered, I want an exchange before the weekend.",
    "Your app shows an error when I pay. Contact: {phone}",
)


@dataclass
class World:
    """The generated people, and what was planted in their messages."""

    seed: int = 7
    customers: dict[int, dict] = field(default_factory=dict)
    planted: list[dict] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.random = random.Random(self.seed)
        self.faker = Faker("en_IN")
        self.faker.seed_instance(self.seed)
        self._orders = 0
        self._phones: set[str] = set()

    def _phone(self) -> str:
        while True:
            phone = str(self.random.randint(6, 9)) + "".join(str(self.random.randint(0, 9)) for _ in range(9))
            if phone not in self._phones:
                self._phones.add(phone)
                return phone

    def new_customers(self, count: int, now: datetime) -> list[dict]:
        rows = []
        for _ in range(count):
            customer_id = FIRST_CUSTOMER + len(self.customers)
            first, last = self.faker.first_name(), self.faker.last_name()
            phone = self._phone()
            row = {
                "customer_id": customer_id,
                "full_name": f"{first} {last}",
                # example.com is reserved, so no message can ever reach a real inbox.
                "email": f"{first}.{last}{customer_id % 100_000}@example.com".lower().replace(" ", ""),
                "phone": f"+91{phone}",
                "birth_date": self.faker.date_of_birth(minimum_age=18, maximum_age=80).isoformat(),
                "address": self.faker.street_address().replace("\n", ", "),
                "city": self.random.choice(CITIES),
                "updated_at": now.isoformat(timespec="seconds"),
            }
            self.customers[customer_id] = row
            rows.append(row)
        return rows

    def change_emails(self, count: int, now: datetime) -> list[dict]:
        rows = []
        for customer_id in self.random.sample(sorted(self.customers), count):
            old = self.customers[customer_id]
            new = old | {"email": f"new.{old['email']}", "updated_at": now.isoformat(timespec="seconds")}
            self.customers[customer_id] = new
            rows.append(new)
        return rows

    def orders(self, count: int, now: datetime) -> list[dict]:
        rows = []
        pool = list(self.customers.values())
        for _ in range(count):
            self._orders += 1
            customer = self.random.choice(pool)
            email = customer["email"]
            if self.random.random() < 0.05:
                email = f"guest{self._orders}@example.org"  # bought from the partner, never signed up with us
            elif self.random.random() < 0.2:
                email = email.title()
            placed = now - timedelta(minutes=self.random.randint(1, 55))
            rows.append(
                {
                    "order_id": f"P-{self._orders:07d}",
                    "customer_email": email,
                    "city": customer["city"] if self.random.random() < 0.9 else self.random.choice(CITIES),
                    "amount": round(self.random.uniform(99, 9_999), 2),
                    "order_ts": placed.isoformat(timespec="seconds"),
                }
            )
        return rows

    def tickets(self, count: int, now: datetime) -> list[dict]:
        rows = []
        pool = list(self.customers.values())
        for number in range(1, count + 1):
            customer = self.random.choice(pool)
            ticket_id = f"T-{number:06d}"
            template = self.random.choice(TICKETS)
            values = {}
            for kind, styles, value in (
                ("phone", PHONE_STYLES, customer["phone"].removeprefix("+91")),
                ("email", EMAIL_STYLES, customer["email"]),
            ):
                style = self.random.choice(sorted(styles))
                values[kind] = styles[style](value)
                if f"{{{kind}}}" in template:
                    self.planted.append(
                        {
                            "ticket_id": ticket_id,
                            "kind": kind,
                            "style": style,
                            "text": values[kind].strip("<>"),
                        }
                    )
            rows.append(
                {
                    "ticket_id": ticket_id,
                    "customer_id": customer["customer_id"],
                    "body": template.format(**values),
                    "created_at": (now - timedelta(hours=self.random.randint(1, 72))).isoformat(timespec="seconds"),
                }
            )
        return rows

    def consents(self, now: datetime) -> list[dict]:
        return [
            {
                "consent_id": f"C-{customer_id}-{purpose}",
                "customer_id": customer_id,
                "purpose": purpose,
                "given_at": now.isoformat(timespec="seconds"),
                "withdrawn_at": now.isoformat(timespec="seconds") if self.random.random() < 0.1 else None,
            }
            for customer_id in self.customers
            for purpose in ("service", "marketing")
        ]


# What a partner might do without telling anyone.
DRIFTS: dict[str, Callable[[dict], dict]] = {
    "rename_column": lambda r: {("town" if k == "city" else k): v for k, v in r.items()},
    "amount_as_text": lambda r: r | {"amount": str(r["amount"])},
    "extra_column": lambda r: r | {"channel": "app"},
}


def drift(rows: list[dict], kind: str) -> list[dict]:
    return [DRIFTS[kind](row) for row in rows]


def spoil(rows: list[dict]) -> list[dict]:
    """A few broken rows of the kind that turn up in any feed."""
    if len(rows) < 3:
        return []
    broken = [dict(r) for r in rows[:3]]
    broken[0]["order_id"], broken[0]["amount"] = "P-BAD-1", -50
    broken[1]["order_id"], broken[1]["city"] = "P-BAD-2", None
    del broken[2]["order_ts"]
    broken[2]["order_id"] = "P-BAD-3"
    return broken


def land(landing: Path, source: str, name: str, rows: list[dict]) -> Path:
    folder = landing / source
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name}.jsonl"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8", newline="\n")
    return path


def fill(landing: Path, now: datetime, customers: int = 200, orders: int = 600, tickets: int = 150) -> World:
    """Two deliveries. Between them some customers change their email, so old orders carry the old one."""
    world = World()
    land(landing, "customers", "customers_0001", world.new_customers(customers, now - timedelta(days=1)))
    land(landing, "orders", "orders_0001", world.orders(orders // 2, now))
    land(landing, "customers", "customers_0002", world.change_emails(max(customers // 20, 1), now))
    second = world.orders(orders - orders // 2, now)
    land(landing, "orders", "orders_0002", second + spoil(second))
    land(landing, "support_tickets", "tickets_0001", world.tickets(tickets, now))
    land(landing, "consents", "consents_0001", world.consents(now))
    return world
