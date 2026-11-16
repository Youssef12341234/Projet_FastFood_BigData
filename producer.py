"""Generate the Part 2 historical order file when the course producer is unavailable."""

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


CITIES = (
    "Casablanca",
    "Rabat",
    "Marrakech",
    "Fes",
    "Tanger",
    "Agadir",
)
STATUSES = ("DELIVERED", "CANCELLED", "PREPARING", "PENDING")
STATUS_WEIGHTS = (0.78, 0.08, 0.08, 0.06)


def build_order(index: int, rng: random.Random, start_time: datetime) -> dict:
    city = rng.choice(CITIES)
    event_time = start_time + timedelta(seconds=rng.randrange(30 * 24 * 60 * 60))
    return {
        "order_id": f"ORD-{index:07d}",
        "restaurant_id": f"R-{rng.randint(1, 200):03d}",
        "customer_id": f"C-{rng.randint(1, 10000):05d}",
        "city": city,
        "status": rng.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0],
        "amount_mad": round(rng.uniform(25, 500), 2),
        "items_count": rng.randint(1, 8),
        "distance_km": round(rng.uniform(0.2, 15), 1),
        "courier_id": f"L-{city[:3].upper()}-{rng.randint(1, 50):02d}",
        "event_time": event_time.isoformat().replace("+00:00", "Z"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate historical FastFood.ma orders.")
    parser.add_argument("--mode", choices=("file",), required=True)
    parser.add_argument("--n", type=int, required=True, help="Number of orders to generate.")
    args = parser.parse_args()
    if args.n <= 0:
        parser.error("--n must be a positive integer")

    output_path = Path(__file__).resolve().parent / "data" / "orders_history.jsonl"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(20261115)
    start_time = datetime(2026, 10, 1, tzinfo=timezone.utc)

    with output_path.open("w", encoding="utf-8", newline="\n") as output_file:
        for index in range(1, args.n + 1):
            order = build_order(index, rng, start_time)
            output_file.write(json.dumps(order, separators=(",", ":")) + "\n")

    print(f"Generated {args.n} orders in {output_path}")


if __name__ == "__main__":
    main()
