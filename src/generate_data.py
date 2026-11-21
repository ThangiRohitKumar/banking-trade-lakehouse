"""Generate fake US, EU and APAC trade CSVs, one file per region per BATCH, with realistic dirt baked in.

Each region "exports" in its own style, exactly like real upstream systems:
  US   : MM/dd/yyyy timestamps, dot decimals, USD
  EU   : dd/MM/yyyy timestamps, COMMA decimals ("101,25"), EUR / GBP
  APAC : yyyy-MM-dd timestamps, dot decimals, JPY / SGD / HKD

Dirt injected on purpose so Silver has something to clean:
  ~3% exact duplicate rows      -> removed with dropDuplicates()
  ~4% amended trades            -> same trade_id, later updated_at; keep latest via row_number()
  ~1% broken rows               -> empty trade_id / non-numeric quantity -> quarantined
  messy text                    -> " buy ", "SELL", "Sell" -> trimmed + upper-cased

Batches (set BATCH=2, 3, ...): each batch is the NEXT week of trades with new trade_ids,
plus late corrections (~5%) to trades from the previous batch. Batch N always rewrites
batches 1..N too; the data is seeded, so earlier files come out byte-for-byte identical.
"""
import csv
import glob
import os
import random
import re
from datetime import datetime, timedelta

OUT_DIR = os.environ.get("LANDING_DIR", "data/landing")
ROWS_PER_REGION = int(os.environ.get("ROWS_PER_REGION", "5000"))
BATCH = int(os.environ.get("BATCH", "1"))
DAYS = 7
START = datetime(2026, 11, 9)

REGIONS = {
    "us":   {"fmt": "%m/%d/%Y %H:%M:%S", "currencies": ["USD"], "comma_decimal": False,
             "symbols": {"AAPL": 190, "MSFT": 410, "JPM": 200, "UST10Y": 98, "SPY": 560}},
    "eu":   {"fmt": "%d/%m/%Y %H:%M:%S", "currencies": ["EUR", "GBP"], "comma_decimal": True,
             "symbols": {"SAP": 180, "ASML": 700, "HSBA": 7, "BUND10Y": 99, "SX5E": 4900}},
    "apac": {"fmt": "%Y-%m-%d %H:%M:%S", "currencies": ["JPY", "SGD", "HKD"], "comma_decimal": False,
             "symbols": {"7203.T": 2800, "D05.SI": 35, "0700.HK": 380, "JGB10Y": 100, "N225": 38000}},
}
ASSET_CLASS = {"UST10Y": "BOND", "BUND10Y": "BOND", "JGB10Y": "BOND",
               "SPY": "ETF", "SX5E": "INDEX", "N225": "INDEX"}  # everything else is EQUITY
SIDES = ["BUY", "SELL", " buy ", "Sell", "sell"]
QUANTITIES = [10, 50, 100, 250, 500, 1000]
HEADER = ["trade_id", "account_id", "trader_id", "symbol", "asset_class", "side",
          "quantity", "price", "currency", "trade_ts", "updated_at"]


def fmt_num(x, comma):
    s = f"{x:.2f}"
    return s.replace(".", ",") if comma else s


def make_rows(region, cfg, rng, batch, prev_rows):
    """Return (base rows of this batch, all rows to write incl. dirt and late corrections)."""
    start = START + timedelta(days=DAYS * (batch - 1))
    offset = ROWS_PER_REGION * (batch - 1)  # new trade_ids per batch
    rows = []
    for i in range(ROWS_PER_REGION):
        sym, base = rng.choice(list(cfg["symbols"].items()))
        ts = start + timedelta(days=rng.randrange(DAYS), seconds=rng.randrange(8 * 3600) + 8 * 3600)
        rows.append({
            "trade_id": f"{region.upper()}-{i + offset:07d}",
            "account_id": f"ACC{rng.randint(1, 300):04d}",
            "trader_id": f"{region.upper()}T{rng.randint(1, 25):02d}",
            "symbol": sym,
            "asset_class": ASSET_CLASS.get(sym, "EQUITY"),
            "side": rng.choice(SIDES),
            "quantity": str(rng.choice(QUANTITIES)),
            "price": fmt_num(base * rng.uniform(0.97, 1.03), cfg["comma_decimal"]),
            "currency": rng.choice(cfg["currencies"]),
            "trade_ts": ts.strftime(cfg["fmt"]),
            "updated_at": ts.strftime(cfg["fmt"]),
            "_ts": ts,
        })

    extra = []
    # amended trades: same trade_id, quantity changed, updated 1-90 min later
    for r in rng.sample(rows, int(len(rows) * 0.04)):
        a = dict(r)
        a["quantity"] = str(int(r["quantity"]) * 2)
        a["updated_at"] = (r["_ts"] + timedelta(minutes=rng.randint(1, 90))).strftime(cfg["fmt"])
        extra.append(a)
    # exact duplicates (upstream resent the same line)
    extra += [dict(r) for r in rng.sample(rows, int(len(rows) * 0.03))]
    # broken rows
    for r in rng.sample(rows, int(len(rows) * 0.01)):
        b = dict(r)
        if rng.random() < 0.5:
            b["trade_id"] = ""
        else:
            b["quantity"] = "abc"
        b["trade_id"] = b["trade_id"] and b["trade_id"] + "-BAD"  # keep ids unique vs originals
        extra.append(b)
    # late corrections: last week's trades re-sent this week with a new quantity
    for r in rng.sample(prev_rows, int(len(prev_rows) * 0.05)) if prev_rows else []:
        c = dict(r)
        c["quantity"] = str(rng.choice([q for q in QUANTITIES if q != int(r["quantity"])]))
        c["updated_at"] = (start + timedelta(hours=rng.randint(9, 17))).strftime(cfg["fmt"])
        extra.append(c)

    all_rows = rows + extra
    rng.shuffle(all_rows)
    return rows, all_rows


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    # Bronze reads every batch file on disk, so drop batches above BATCH or they would still be loaded
    for path in glob.glob(os.path.join(OUT_DIR, "trades_*_batch*.csv")):
        m = re.search(r"_batch(\d+)\.csv$", path)
        if m and int(m.group(1)) > BATCH:
            os.remove(path)
            print(f"removed {path} (batch above BATCH={BATCH})")
    prev = {}
    for batch in range(1, BATCH + 1):
        rng = random.Random(41 + batch)  # batch 1 = seed 42, same data as always
        for region, cfg in REGIONS.items():
            base, rows = make_rows(region, cfg, rng, batch, prev.get(region))
            prev[region] = base
            path = os.path.join(OUT_DIR, f"trades_{region}_batch{batch}.csv")
            with open(path, "w", newline="", encoding="utf-8") as f:
                # EU files use ';' as separator because their decimals use ','
                w = csv.DictWriter(f, fieldnames=HEADER, extrasaction="ignore",
                                   delimiter=";" if cfg["comma_decimal"] else ",")
                w.writeheader()
                w.writerows(rows)
            print(f"wrote {len(rows):>6} rows -> {path}")


if __name__ == "__main__":
    main()
