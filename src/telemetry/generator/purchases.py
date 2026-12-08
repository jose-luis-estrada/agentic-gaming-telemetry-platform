"""purchases for one day: single producer, no seeded defects (spec 5a)."""

import numpy as np
import pyarrow as pa

from telemetry.generator.events import DAY_US
from telemetry.generator.profiles import Profile

ITEMS = 200
CATEGORIES = ["cosmetic", "booster", "currency_pack", "season_pass", "bundle"]
CURRENCIES = ["USD", "EUR", "GBP"]


def generate_purchases(
    profile: Profile,
    day: int,
    epoch_us: int,
    players: np.ndarray,
    id_offset: int,
    schema: pa.Schema,
) -> tuple[pa.Table, np.ndarray]:
    """Rows sorted by purchase time, and their timestamps (µs). `players` must be non-empty."""
    rng = np.random.default_rng([profile.seed, 1, day])
    m = profile.purchases_per_day
    ts = np.sort(epoch_us + day * DAY_US + rng.integers(0, DAY_US, m))
    item = rng.integers(0, ITEMS, m)
    columns = {
        "purchase_id": pa.array([f"pu{id_offset + i:010d}" for i in range(m)]),
        "player_id": pa.array([f"pl{i:07d}" for i in players[rng.integers(0, len(players), m)]]),
        "item_id": pa.array([f"item{i:03d}" for i in item]),
        "item_category": pa.array(CATEGORIES).take(pa.array(item % len(CATEGORIES))),
        "currency": pa.array(CURRENCIES).take(pa.array(rng.integers(0, len(CURRENCIES), m))),
        "price_usd": pa.array(np.round(rng.uniform(0.99, 99.99, m), 2)),
        "purchase_timestamp": pa.array(ts, pa.timestamp("us", tz="UTC")),
    }
    return pa.table([columns[f.name] for f in schema], schema=schema), ts
