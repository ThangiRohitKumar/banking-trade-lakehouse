"""DASHBOARD: turn the Gold table into one self-contained HTML page (no internet, no JS libraries).

The page is written to data/dashboard/index.html, then docker compose uploads it to
MinIO at lakehouse/dashboard/index.html, readable at
http://localhost:9000/lakehouse/dashboard/index.html
"""
import html
import os
from collections import defaultdict
from datetime import datetime, timezone

from spark_session import GOLD

OUT_DIR = os.environ.get("DASHBOARD_DIR", "/app/data/dashboard")
REGIONS = ["US", "EU", "APAC"]                     # fixed order = fixed colour slot
ASSETS = ["EQUITY", "INDEX", "ETF", "BOND"]
LABEL = {"EQUITY": "Equity", "INDEX": "Index", "ETF": "ETF", "BOND": "Bond"}


def usd(x):
    """$6.70B / $48.1M / $12.0K: short enough to read at a glance."""
    sign, x = ("-" if x < 0 else ""), abs(float(x))
    for unit, div, dp in (("B", 1e9, 2), ("M", 1e6, 1), ("K", 1e3, 1)):
        if x >= div:
            return f"{sign}${x / div:.{dp}f}{unit}"
    return f"{sign}${x:,.0f}"


def nice_max(v):
    """Round an axis maximum up to a tidy number, so 4 gridlines land on round values."""
    mag = 10 ** (len(str(int(v))) - 1)
    for step in (1, 1.2, 1.6, 2, 2.4, 3, 4, 5, 6, 8, 10):
        if step * mag >= v:
            return step * mag
    return 10 * mag


def bar(x, y, w, h, round_end, tip, cls):
    """A bar whose data end gets a 4px radius; the baseline end stays square."""
    h = max(h, 0.5)
    t = html.escape(tip, quote=True)
    if not round_end or h < 4 or w < 8:
        return f'<rect class="{cls}" x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" data-tip="{t}" aria-label="{t}"/>'
    if round_end == "top":
        d = f"M{x},{y + h}V{y + 4}Q{x},{y} {x + 4},{y}H{x + w - 4}Q{x + w},{y} {x + w},{y + 4}V{y + h}Z"
    else:  # right
        d = f"M{x},{y}H{x + w - 4}Q{x + w},{y} {x + w},{y + 4}V{y + h - 4}Q{x + w},{y + h} {x + w - 4},{y + h}H{x}Z"
    return f'<path class="{cls}" d="{d}" data-tip="{t}" aria-label="{t}"/>'


def daily_chart(rows):
    """Stacked bars: total USD notional per day, one segment per region."""
    by_day = defaultdict(lambda: defaultdict(float))
    counts = defaultdict(lambda: defaultdict(int))
    for r in rows:
        by_day[r["trade_date"]][r["region"]] += float(r["total_notional_usd"])
        counts[r["trade_date"]][r["region"]] += r["trade_count"]
    days = sorted(by_day)
    ymax = nice_max(max(sum(v.values()) for v in by_day.values()))

    W, H, L, R, T, B = 720, 300, 64, 64, 12, 30
    pw, ph = W - L - R, H - T - B
    slot = pw / len(days)
    bw = min(56, slot * 0.6)
    out = []
    for i in range(5):  # gridlines + y labels
        v = ymax * i / 4
        y = T + ph - ph * i / 4
        out.append(f'<line class="grid" x1="{L}" x2="{W - R}" y1="{y:.1f}" y2="{y:.1f}"/>')
        out.append(f'<text class="axis" x="{L - 8}" y="{y + 4:.1f}" text-anchor="end">{usd(v) if v else "$0"}</text>')
    for i, d in enumerate(days):
        x = L + slot * i + (slot - bw) / 2
        base = T + ph
        day_total = sum(by_day[d].values())
        for j, reg in enumerate(REGIONS):
            v = by_day[d][reg]
            h = ph * v / ymax
            top = j == len(REGIONS) - 1
            seg_h = h if top else h - 2  # 2px surface gap between stacked segments
            out.append(bar(x, base - h, bw, seg_h, "top" if top else None,
                           f"{d:%a %d %b} - {reg}: {usd(v)} ({counts[d][reg]:,} trades) - day total {usd(day_total)}",
                           f"s{j + 1}"))
            if i == len(days) - 1:  # direct labels beside the last bar
                out.append(f'<text class="dlabel" x="{x + bw + 8:.1f}" y="{base - h + max(h, 12) / 2 + 4:.1f}">{reg}</text>')
            base -= h
        out.append(f'<text class="axis" x="{x + bw / 2:.1f}" y="{H - 10}" text-anchor="middle">{d:%a %d}</text>')
    out.append(f'<line class="baseline" x1="{L}" x2="{W - R}" y1="{T + ph}" y2="{T + ph}"/>')
    return (f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="Daily USD notional by region, stacked bars">'
            + "".join(out) + "</svg>")


def asset_chart(rows):
    """Grouped horizontal bars: USD notional per asset class, one bar per region."""
    tot = defaultdict(float)
    for r in rows:
        tot[(r["asset_class"], r["region"])] += float(r["total_notional_usd"])
    assets = [a for a in ASSETS if any(tot[(a, reg)] for reg in REGIONS)]
    xmax = nice_max(max(tot.values()))

    W, L, R, T = 720, 72, 80, 8
    bh, gap, group_gap = 16, 2, 18
    pw = W - L - R
    out, y0 = [], T
    for a in assets:
        regs = [(j, reg) for j, reg in enumerate(REGIONS) if tot[(a, reg)]]  # skip regions that don't trade it
        group_h = len(regs) * (bh + gap) - gap
        out.append(f'<text class="cat" x="{L - 10}" y="{y0 + group_h / 2 + 4:.1f}" text-anchor="end">{LABEL[a]}</text>')
        for k, (j, reg) in enumerate(regs):
            v = tot[(a, reg)]
            y = y0 + k * (bh + gap)
            w = pw * v / xmax
            out.append(bar(L, y, w, bh, "right", f"{LABEL[a]} - {reg}: {usd(v)}", f"s{j + 1}"))
            out.append(f'<text class="vlabel" x="{L + w + 6:.1f}" y="{y + bh - 4:.1f}">{reg} {usd(v)}</text>')
        y0 += group_h + group_gap
    H = y0 - group_gap / 2
    grid = [f'<line class="grid" x1="{L + pw * i / 4:.1f}" x2="{L + pw * i / 4:.1f}" y1="{T}" y2="{H}"/>'
            f'<text class="axis" x="{L + pw * i / 4:.1f}" y="{H + 14}" text-anchor="middle">{usd(xmax * i / 4)}</text>'
            for i in range(1, 5)]
    out = grid + out + [f'<line class="baseline" x1="{L}" x2="{L}" y1="{T}" y2="{H}"/>']
    H += 20
    return (f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="USD notional by asset class and region, grouped bars">'
            + "".join(out) + "</svg>")


def funnel(stats):
    """How raw rows became clean trades: one neutral bar per pipeline stage."""
    steps = [("Raw rows landed (Bronze)", stats["bronze"], "Everything the three desks sent"),
             ("Broken rows quarantined", -stats["quarantined"], "Missing trade_id or bad quantity, kept for review"),
             ("Exact duplicates removed", -stats["exact_dupes_removed"], "dropDuplicates()"),
             ("Older trade versions removed", -stats["old_versions_removed"], "row_number(): keep latest updated_at"),
             ("Clean trades (Silver)", stats["silver"], "One row per real trade")]
    top = stats["bronze"]
    rows = []
    for name, n, why in steps:
        pct = abs(n) / top * 100
        kind = "removed" if n < 0 else "kept"
        rows.append(f'<div class="frow"><div class="fname">{name}<span>{html.escape(why)}</span></div>'
                    f'<div class="ftrack"><div class="fbar {kind}" style="width:{max(pct, 0.6):.2f}%"></div></div>'
                    f'<div class="fnum">{"-" if n < 0 else ""}{abs(n):,}</div></div>')
    return "".join(rows)


def table(rows):
    head = ("Date", "Region", "Asset class", "Trades", "Notional (USD)", "Buy (USD)", "Sell (USD)",
            "Net flow (USD)", "Avg trade (USD)", "Traders", "Accounts")
    body = []
    for r in rows:
        net = float(r["net_flow_usd"])
        body.append(
            f'<tr><td>{r["trade_date"]}</td><td>{r["region"]}</td><td>{LABEL.get(r["asset_class"], r["asset_class"])}</td>'
            f'<td>{r["trade_count"]:,}</td><td>{float(r["total_notional_usd"]):,.2f}</td>'
            f'<td>{float(r["buy_notional_usd"]):,.2f}</td><td>{float(r["sell_notional_usd"]):,.2f}</td>'
            f'<td class="{"neg" if net < 0 else "pos"}">{"▲" if net >= 0 else "▼"} {net:,.2f}</td>'
            f'<td>{float(r["avg_trade_size_usd"]):,.2f}</td><td>{r["active_traders"]}</td><td>{r["active_accounts"]}</td></tr>')
    return ("<table><thead><tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr></thead><tbody>"
            + "".join(body) + "</tbody></table>")


def render(rows, stats):
    total = sum(float(r["total_notional_usd"]) for r in rows)
    trades = sum(r["trade_count"] for r in rows)
    net = sum(float(r["net_flow_usd"]) for r in rows)
    buy = sum(float(r["buy_notional_usd"]) for r in rows)
    days = sorted({r["trade_date"] for r in rows})
    assert trades == stats["silver"], "dashboard trade count must reconcile with Silver"
    now = datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M UTC")
    legend = "".join(f'<span class="key"><i class="sw s{j + 1}"></i>{r}</span>' for j, r in enumerate(REGIONS))

    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Trade Lakehouse Dashboard</title>
<style>
:root {{ color-scheme: light;
  --page:#f9f9f7; --surface:#fcfcfb; --ink:#0b0b0b; --ink2:#52514e; --muted:#898781;
  --grid:#e1e0d9; --base:#c3c2b7; --ring:rgba(11,11,11,.10);
  --s1:#2a78d6; --s2:#eb6834; --s3:#1baf7a; --kept:#52514e; --removed:#c3c2b7; --up:#006300; --down:#d03b3b; }}
@media (prefers-color-scheme: dark) {{ :root:not([data-theme="light"]) {{ color-scheme: dark;
  --page:#0d0d0d; --surface:#1a1a19; --ink:#f0efec; --ink2:#c3c2b7; --muted:#898781;
  --grid:#2c2c2a; --base:#383835; --ring:rgba(255,255,255,.10);
  --s1:#3987e5; --s2:#d95926; --s3:#199e70; --kept:#c3c2b7; --removed:#52514e; --up:#0ca30c; --down:#e66767; }} }}
:root[data-theme="dark"] {{ color-scheme: dark;
  --page:#0d0d0d; --surface:#1a1a19; --ink:#f0efec; --ink2:#c3c2b7; --muted:#898781;
  --grid:#2c2c2a; --base:#383835; --ring:rgba(255,255,255,.10);
  --s1:#3987e5; --s2:#d95926; --s3:#199e70; --kept:#c3c2b7; --removed:#52514e; --up:#0ca30c; --down:#e66767; }}
* {{ box-sizing:border-box; }}
body {{ margin:0; background:var(--page); color:var(--ink); font:14px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif; }}
main {{ max-width:1120px; margin:0 auto; padding:28px 16px 48px; }}
h1 {{ font-size:24px; margin:0 0 4px; }} h2 {{ font-size:16px; margin:0 0 2px; }}
.sub {{ color:var(--ink2); margin:0 0 20px; }} .note {{ color:var(--muted); font-size:12.5px; margin:0 0 12px; }}
.card {{ background:var(--surface); border:1px solid var(--ring); border-radius:12px; padding:18px; margin-bottom:16px; }}
.kpis {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(200px,1fr)); gap:12px; margin-bottom:16px; }}
.kpi {{ background:var(--surface); border:1px solid var(--ring); border-radius:12px; padding:14px 16px; }}
.kpi b {{ display:block; font-size:28px; font-weight:650; letter-spacing:-.01em; font-variant-numeric:tabular-nums; }}
.kpi span {{ color:var(--ink2); font-size:13px; }} .kpi small {{ display:block; color:var(--muted); font-size:12px; }}
.legend {{ display:flex; gap:16px; margin:6px 0 10px; color:var(--ink2); font-size:13px; }}
.key {{ display:inline-flex; align-items:center; gap:6px; }} .sw {{ width:12px; height:12px; border-radius:3px; display:inline-block; }}
svg {{ width:100%; max-width:760px; height:auto; display:block; }}
svg text {{ font-family:inherit; }} .axis {{ fill:var(--muted); font-size:11px; }}
.dlabel,.cat {{ fill:var(--ink2); font-size:12px; }} .vlabel {{ fill:var(--ink2); font-size:11px; font-variant-numeric:tabular-nums; }}
.grid {{ stroke:var(--grid); stroke-width:1; }} .baseline {{ stroke:var(--base); stroke-width:1; }}
.s1 {{ fill:var(--s1); background:var(--s1); }} .s2 {{ fill:var(--s2); background:var(--s2); }} .s3 {{ fill:var(--s3); background:var(--s3); }}
[data-tip]:hover {{ opacity:.82; }}
.frow {{ display:grid; grid-template-columns:minmax(150px,1.3fr) 2fr 70px; gap:12px; align-items:center; padding:7px 0; border-top:1px solid var(--grid); }}
.frow:first-child {{ border-top:0; }} .fname {{ font-size:13px; }} .fname span {{ display:block; color:var(--muted); font-size:12px; }}
.ftrack {{ height:14px; }} .fbar {{ height:100%; border-radius:0 4px 4px 0; }} .kept {{ background:var(--kept); }} .removed {{ background:var(--removed); }}
.fnum {{ text-align:right; font-variant-numeric:tabular-nums; font-weight:600; }}
.tablewrap {{ max-height:420px; overflow:auto; border:1px solid var(--ring); border-radius:8px; }}
table {{ border-collapse:collapse; width:100%; font-size:12.5px; font-variant-numeric:tabular-nums; }}
th,td {{ padding:7px 10px; text-align:right; white-space:nowrap; border-bottom:1px solid var(--grid); }}
th:nth-child(-n+3),td:nth-child(-n+3) {{ text-align:left; }}
th {{ position:sticky; top:0; background:var(--surface); color:var(--ink2); font-weight:600; }}
.pos {{ color:var(--up); }} .neg {{ color:var(--down); }}
#tip {{ position:fixed; pointer-events:none; background:var(--ink); color:var(--surface); padding:6px 9px; border-radius:6px; font-size:12px; max-width:320px; z-index:9; }}
footer {{ color:var(--muted); font-size:12px; margin-top:8px; }}
</style></head><body><main>
<h1>Banking Trade Lakehouse</h1>
<p class="sub">Daily trading across the US, EU and APAC desks, {days[0]:%d %b} to {days[-1]:%d %b %Y}. Every amount is converted to US dollars. Refreshed {now}.</p>

<div class="kpis">
  <div class="kpi"><span>Total traded (notional)</span><b>{usd(total)}</b><small>value of every clean trade</small></div>
  <div class="kpi"><span>Clean trades</span><b>{trades:,}</b><small>after cleaning {stats["bronze"]:,} raw rows</small></div>
  <div class="kpi"><span>Net flow (buys - sells)</span><b class="{"pos" if net >= 0 else "neg"}">{"▲" if net >= 0 else "▼"} {usd(net)}</b><small>{"more buying than selling" if net >= 0 else "more selling than buying"}</small></div>
  <div class="kpi"><span>Buy share</span><b>{buy / total * 100:.1f}%</b><small>of total notional</small></div>
</div>

<section class="card"><h2>How much was traded each day</h2>
  <p class="note">Each bar is one day, split by region. Hover a segment for the exact amount.</p>
  <div class="legend">{legend}</div>{daily_chart(rows)}</section>

<section class="card"><h2>What was traded</h2>
  <p class="note">Total notional per asset class, one bar per region that trades it.</p>
  <div class="legend">{legend}</div>{asset_chart(rows)}</section>

<section class="card"><h2>How the raw data was cleaned</h2>
  <p class="note">From raw rows in Bronze to trusted trades in Silver. Strong bars are rows kept, faint bars are rows removed.</p>
  {funnel(stats)}</section>

<section class="card"><h2>Gold table: daily summary</h2>
  <p class="note">The exact numbers behind the charts. One row per day, region and asset class ({len(rows)} rows). Scroll for more.</p>
  <div class="tablewrap">{table(rows)}</div></section>

<footer>Source: <code>{GOLD}</code> (Delta Lake). Built by <code>src/dashboard.py</code>.</footer>
</main><div id="tip" hidden></div>
<script>
const tip = document.getElementById('tip');
document.querySelectorAll('[data-tip]').forEach(el => {{
  el.addEventListener('mousemove', e => {{
    tip.textContent = el.dataset.tip; tip.hidden = false;
    const x = Math.min(e.clientX + 14, innerWidth - tip.offsetWidth - 8);
    tip.style.left = x + 'px'; tip.style.top = (e.clientY + 14) + 'px';
  }});
  el.addEventListener('mouseleave', () => tip.hidden = true);
}});
</script></body></html>"""


def run(spark, stats):
    rows = [r.asDict() for r in spark.read.format("delta").load(GOLD)
            .orderBy("trade_date", "region", "asset_class").collect()]  # 63 rows: safe to collect
    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, "index.html")
    with open(path, "w", encoding="utf-8") as f:
        f.write(render(rows, stats))
    print(f"[dashboard] wrote {path}")
    return path
