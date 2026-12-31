"""Create made-up raw orders, one JSON object per line. Some orders appear several times."""
import json
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

STATES = ["WAITING_ACCEPTANCE", "SHIPPING", "SHIPPED"]
MARKETPLACES = ["market_a", "market_b", "market_c"]


def make_rows(orders, seed=1):
    rng = random.Random(seed)  # the same seed always gives the same data
    start = datetime(2026, 1, 1)
    for number in range(orders):
        updated = start + timedelta(minutes=rng.randrange(60 * 24 * 90))
        price = f"{rng.randrange(1000, 20000) / 100:.2f}"
        # An order moves through the states, and each change arrives as a new row.
        for state in STATES[: rng.randint(1, 3)]:
            yield {
                "marketplace_code": MARKETPLACES[number % 3],
                "order_id": f"ORDER-{number:07d}",
                "order_state": state,
                "total_price": price,
                "updated_at": updated.strftime("%Y-%m-%dT%H:%M:%S"),
            }
            updated += timedelta(hours=rng.randint(1, 48))


def write_files(folder, orders, files=4):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    outputs = [open(folder / f"orders_{i}.jsonl", "w") for i in range(files)]
    count = 0
    for count, row in enumerate(make_rows(orders), start=1):
        outputs[count % files].write(json.dumps(row) + "\n")
    for output in outputs:
        output.close()
    return count


if __name__ == "__main__":
    total = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000
    print(f"Wrote {write_files('data/raw', total)} rows for {total} orders")
