"""Synthetic payment-event generator.

Produces one day of raw, messy payment events the way a card processor's webhook feed
actually looks: retries that duplicate events, events that arrive a day late, and a small
share of malformed records. Output is newline-delimited JSON under
``<landing>/event_date=YYYY-MM-DD/events.jsonl`` plus reference data (merchants, FX rates).

Deterministic for a given seed and date, so pipeline runs and tests are reproducible.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

CURRENCIES = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "INR": 0.012, "CAD": 0.73}
CATEGORIES = ["grocery", "restaurants", "travel", "electronics", "subscriptions", "pharmacy"]
STATES = ["MA", "NY", "CA", "TX", "WA", "IL", "FL", "NJ"]
N_MERCHANTS = 40


def _rng(seed: int, day: date) -> random.Random:
    return random.Random(f"{seed}-{day.isoformat()}")


def write_merchants(out_dir: Path, seed: int = 7) -> Path:
    """Merchant reference data. Stable across days (one row per merchant)."""
    rng = random.Random(seed)
    path = out_dir / "reference" / "merchants.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["merchant_id", "merchant_name", "category", "state", "onboarded_on"])
        for i in range(1, N_MERCHANTS + 1):
            onboarded = date(2025, 1, 1) + timedelta(days=rng.randint(0, 300))
            w.writerow([f"M{i:04d}", f"Merchant {i:02d}", rng.choice(CATEGORIES),
                        rng.choice(STATES), onboarded.isoformat()])
    return path


def write_fx_rates(out_dir: Path, day: date, seed: int = 7) -> Path:
    """Daily FX rates to USD with a little day-to-day drift."""
    rng = _rng(seed, day)
    path = out_dir / "reference" / "fx_rates" / f"{day.isoformat()}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["rate_date", "currency", "rate_to_usd"])
        for ccy, base in CURRENCIES.items():
            rate = 1.0 if ccy == "USD" else round(base * rng.uniform(0.98, 1.02), 6)
            w.writerow([day.isoformat(), ccy, rate])
    return path


def _event(txn_id: str, merchant_id: str, event_type: str, amount: float, ccy: str,
           ts: datetime, country: str) -> dict:
    return {
        "event_id": str(uuid.UUID(int=random.getrandbits(128))),
        "txn_id": txn_id,
        "merchant_id": merchant_id,
        "event_type": event_type,
        "amount": f"{amount:.2f}",
        "currency": ccy,
        "card_country": country,
        "event_ts": ts.isoformat().replace("+00:00", "Z"),
    }


def generate_day(out_dir: Path, day: date, n_txns: int = 2000, seed: int = 7) -> Path:
    """Generate one day of raw events. Returns the landing file path."""
    rng = _rng(seed, day)
    random.seed(f"ids-{seed}-{day}")  # event ids come from the global RNG, seeded per day

    events: list[dict] = []
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    for n in range(n_txns):
        txn_id = f"T{day:%Y%m%d}{n:06d}"
        merchant = f"M{rng.randint(1, N_MERCHANTS):04d}"
        ccy = rng.choices(list(CURRENCIES), weights=[70, 10, 6, 8, 6])[0]
        amount = round(rng.lognormvariate(3.3, 0.9), 2)
        country = "US" if rng.random() < 0.85 else rng.choice(["GB", "IN", "DE", "CA"])
        ts = start + timedelta(seconds=rng.randint(0, 86_399))

        events.append(_event(txn_id, merchant, "AUTHORIZED", amount, ccy, ts, country))
        roll = rng.random()
        if roll < 0.04:
            events.append(_event(txn_id, merchant, "FAILED", amount, ccy, ts + timedelta(seconds=2), country))
            continue
        captured_at = ts + timedelta(minutes=rng.randint(1, 240))
        events.append(_event(txn_id, merchant, "CAPTURED", amount, ccy, captured_at, country))
        if roll > 0.95:
            refund = amount if rng.random() < 0.7 else round(amount * rng.uniform(0.2, 0.8), 2)
            events.append(_event(txn_id, merchant, "REFUNDED", refund, ccy,
                                 captured_at + timedelta(hours=rng.randint(1, 20)), country))

    # Webhook retries: ~2% of events delivered twice with the same event_id.
    events += [dict(e) for e in rng.sample(events, k=len(events) // 50)]

    # Malformed records the pipeline must quarantine instead of crash on.
    bad = [
        {**rng.choice(events), "event_id": f"bad-{i}", "amount": "-5.00"} for i in range(5)
    ] + [
        {**rng.choice(events), "event_id": f"bad-ccy-{i}", "currency": "XYZ"} for i in range(3)
    ] + [
        {**rng.choice(events), "event_id": f"bad-ts-{i}", "event_ts": "not-a-time"} for i in range(3)
    ] + [
        {**rng.choice(events), "event_id": f"bad-txn-{i}", "txn_id": None} for i in range(2)
    ]
    events += bad
    rng.shuffle(events)

    path = out_dir / "landing" / f"event_date={day.isoformat()}" / "events.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")
        f.write("{this is not json\n")  # a truncated line, as happens on partial uploads
    return path


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date", required=True, help="YYYY-MM-DD")
    p.add_argument("--out", default="data")
    p.add_argument("--txns", type=int, default=2000)
    args = p.parse_args()

    day = date.fromisoformat(args.date)
    out = Path(args.out)
    write_merchants(out)
    write_fx_rates(out, day)
    print(generate_day(out, day, args.txns))


if __name__ == "__main__":
    main()
