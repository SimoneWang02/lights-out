"""Stage 8: figures for the report (matplotlib) and the interactive map (Folium).

Every function takes plain pandas tables, so the figures can be rebuilt without Spark.
Colours: one fixed palette. Blue is always "night / dark complaints / the score", orange is
always "day / placebo complaints", grey is context. Text is never drawn in a data colour.
"""
from __future__ import annotations

import html
import json
from pathlib import Path

import h3
import matplotlib
import numpy as np
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.lines import Line2D

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

SURFACE = "#fcfcfb"
INK = "#0b0b0b"
INK2 = "#52514e"
MUTED = "#898781"
GRID = "#e1e0d9"
AXIS = "#c3c2b7"
BLUE = "#2a78d6"
ORANGE = "#eb6834"
BLUE_RAMP = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]
ORANGE_RAMP = ["#fbd9cb", "#f6b79d", "#f1936f", "#eb6834", "#c4501f", "#9a3d16", "#6f2b0e"]
VIOLET_RAMP = ["#dcd8f7", "#bcb4ef", "#9a8fe6", "#7667dc", "#5443c2", "#40329a", "#2d2370"]


def _style():
    plt.rcParams.update(
        {
            "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
            "font.family": "sans-serif", "font.size": 10,
            "text.color": INK, "axes.labelcolor": INK2, "axes.edgecolor": AXIS,
            "xtick.color": MUTED, "ytick.color": MUTED, "xtick.labelcolor": INK2, "ytick.labelcolor": INK2,
            "axes.spines.top": False, "axes.spines.right": False,
            "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "grid.linestyle": "-",
            "axes.axisbelow": True, "axes.titlesize": 12, "axes.titleweight": "bold",
            "axes.titlelocation": "left", "legend.frameon": False, "lines.solid_capstyle": "round",
        }
    )


def _title(ax, title: str, subtitle: str = ""):
    ax.set_title(title, pad=22 if subtitle else 10)
    if subtitle:
        ax.text(0, 1.02, subtitle, transform=ax.transAxes, color=INK2, fontsize=9, va="bottom")


def _save(fig, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=180, bbox_inches="tight")
    plt.close(fig)
    return path


# ---------------------------------------------------------------- figures

def hour_month_heatmap(counts: pd.DataFrame, sun_monthly: pd.DataFrame, path: Path) -> Path:
    """counts: month, hour, per_100_days.  sun_monthly: month, sunrise_h, sunset_h (clock hours)."""
    _style()
    grid = counts.pivot(index="hour", columns="month", values="per_100_days").reindex(
        index=range(24), columns=range(1, 13)).fillna(0)
    fig, ax = plt.subplots(figsize=(8.2, 5.6))
    cmap = LinearSegmentedColormap.from_list("blue", [SURFACE, *BLUE_RAMP])
    im = ax.imshow(grid.to_numpy(), aspect="auto", cmap=cmap, origin="upper",
                   extent=(0.5, 12.5, 24, 0), vmin=0)
    ax.grid(False)
    for name, col in (("sunrise", "sunrise_h"), ("sunset", "sunset_h")):
        m = sun_monthly.sort_values("month")
        ax.plot(m["month"], m[col], color=SURFACE, lw=4.5)
        ax.plot(m["month"], m[col], color=INK, lw=2)
        y = float(m[col].iloc[5])
        ax.annotate(name, (6, y), xytext=(0, -9 if name == "sunset" else 9), textcoords="offset points",
                    ha="center", va="center", color=INK, fontsize=9,
                    bbox=dict(boxstyle="round,pad=0.2", fc=SURFACE, ec="none", alpha=0.85))
    ax.set_xticks(range(1, 13), ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"])
    ax.set_yticks(range(0, 25, 3), [f"{h:02d}:00" for h in range(0, 25, 3)])
    ax.set_ylabel("Hour of day (clock time)")
    cb = fig.colorbar(im, ax=ax, pad=0.02, shrink=0.85)
    cb.set_label("Pedestrian crashes per 100 days", color=INK2)
    cb.outline.set_visible(False)
    _title(ax, "Pedestrian crashes by month and hour of day",
           "Crashes with a pedestrian injured or killed, by month and hour. Lines show average sunrise and sunset.")
    return _save(fig, path)


def forest(effects: pd.DataFrame, path: Path) -> Path:
    """One row per run: ratio = RR_night / RR_day with its 95% interval."""
    _style()
    e = effects.reset_index(drop=True)
    n = len(e)
    fig, ax = plt.subplots(figsize=(9.6, 0.52 * n + 1.9))
    y = np.arange(n)[::-1]
    colors = [ORANGE if k == "placebo" else BLUE for k in e["kind"]]
    ax.axvline(1.0, color=AXIS, lw=1.2, zorder=1)
    for yi, (_, r), c in zip(y, e.iterrows(), colors):
        ax.plot([r["ratio_lo"], r["ratio_hi"]], [yi, yi], color=c, lw=2, zorder=2)
        ax.plot(r["ratio"], yi, "o", ms=8.5, color=c, mec=SURFACE, mew=2, zorder=3)
    ax.set_yticks(y, e["label"])
    ax.tick_params(axis="y", length=0)
    ax.grid(axis="y", visible=False)
    lo = min(0.8, float(np.nanmin(e["ratio_lo"])) - 0.05)
    hi = max(1.2, float(np.nanmax(e["ratio_hi"])) + 0.05)
    ax.set_xlim(lo, hi)
    ax.set_ylim(-0.7, n - 0.3)
    ax.set_xlabel("Night rate ratio divided by day rate ratio (1.0 = no lighting effect)")
    tx = ax.get_yaxis_transform()
    ax.text(1.03, n - 0.3, "ratio [95% interval]", transform=tx, color=MUTED, fontsize=8.5, va="bottom")
    ax.text(1.33, n - 0.3, "night crashes\nduring outage", transform=tx, color=MUTED, fontsize=8.5, va="bottom")
    for yi, (_, r) in zip(y, e.iterrows()):
        ax.text(1.03, yi, f"{r['ratio']:.2f} [{r['ratio_lo']:.2f}, {r['ratio_hi']:.2f}]",
                transform=tx, va="center", color=INK2, fontsize=9)
        ax.text(1.33, yi, f"{int(r['night_crashes_outage']):,}", transform=tx, va="center", color=INK2, fontsize=9)
    ax.legend(
        handles=[Line2D([], [], marker="o", color=BLUE, lw=2, ms=7, label="Dark-lamp complaints"),
                 Line2D([], [], marker="o", color=ORANGE, lw=2, ms=7, label="Placebo complaints (lamp works)")],
        loc="upper left", bbox_to_anchor=(0, -0.16 - 0.15 / n), ncol=2,
    )
    _title(ax, "Change in crash risk at night while a streetlight complaint is open",
           "Each row is one way of running the analysis. Bars are 95% bootstrap intervals.")
    return _save(fig, path)


def event_study(es: pd.DataFrame, path: Path, kind: str = "dark") -> Path:
    """Night and day pedestrian crash rates around the report date, indexed to the early pre-period."""
    _style()
    d = es[es["kind"] == kind]
    w = int(d["rel"].max())
    fig, ax = plt.subplots(figsize=(8.6, 4.6))
    ax.axhline(1.0, color=AXIS, lw=1.2)
    ax.axvline(0, color=AXIS, lw=1.2)
    ends = {}
    for period, c in (("day", ORANGE), ("night", BLUE)):
        s = d[d["period"] == period].sort_values("rel").set_index("rel")["per_1000"]
        base = s.loc[-w:-8].mean()
        idx = s / base if base else s
        ax.plot(idx.index, idx.values, "o", ms=3, color=c, alpha=0.3, mew=0)
        smooth = idx.rolling(7, center=True, min_periods=4).mean()
        ax.plot(smooth.index, smooth.values, color=c, lw=2, label=f"{period.capitalize()} crashes")
        ends[period] = (smooth.dropna().index[-1], float(smooth.dropna().iloc[-1]), c)
    gap = abs(ends["day"][1] - ends["night"][1])
    for period, (x, yv, c) in ends.items():
        dy = 0 if gap > 0.04 else (7 if yv >= max(v[1] for v in ends.values()) else -7)
        ax.annotate(period, (x, yv), xytext=(8, dy), textcoords="offset points", va="center",
                    color=INK2, fontsize=9)
        ax.plot(x, yv, "o", ms=7, color=c, mec=SURFACE, mew=2)
    ax.set_xlim(-w - 1, w + 4)
    ax.set_xlabel("Nights relative to the complaint (0 = first night after the report)")
    ax.set_ylabel(f"Crash rate, relative to nights -{w} to -8")
    ax.text(0.4, ax.get_ylim()[1], "reported", color=MUTED, fontsize=8.5, va="top")
    ax.legend(loc="lower left")
    label = "dark-lamp" if kind == "dark" else "placebo"
    _title(ax, f"Pedestrian crashes near {label} complaints, before and after the report",
           "Dots are single nights; lines are 7-night moving averages. Index 1.0 = early pre-report level.")
    return _save(fig, path)


def capture(curve: pd.DataFrame, summary: dict, path: Path) -> Path:
    _style()
    fig, ax = plt.subplots(figsize=(6.6, 5.2))
    x = curve["top_share"] * 100
    ax.plot(x, curve["perfect"] * 100, color=AXIS, lw=1.5, label="Perfect ranking (upper bound)")
    ax.plot(x, curve["arrival"] * 100, color=MUTED, lw=2, label="Arrival order")
    ax.plot(x, curve["score"] * 100, color=BLUE, lw=2, label="Priority score")
    s20, a20 = summary["score_top20"] * 100, summary["arrival_top20"] * 100
    ax.plot([20, 20], [a20, s20], color=INK2, lw=1)
    ax.plot(20, s20, "o", ms=8, color=BLUE, mec=SURFACE, mew=2)
    ax.plot(20, a20, "o", ms=8, color=MUTED, mec=SURFACE, mew=2)
    ax.annotate(f"first 20% by score: {s20:.0f}% of crashes", (20, s20), xytext=(10, 4),
                textcoords="offset points", color=INK, fontsize=9)
    ax.annotate(f"first 20% by arrival: {a20:.0f}%", (20, a20), xytext=(10, -12),
                textcoords="offset points", color=INK2, fontsize=9)
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 100)
    ax.set_xlabel("Share of complaints handled first (%)")
    ax.set_ylabel("Share of nearby night pedestrian crashes covered (%)")
    ax.legend(loc="upper left", bbox_to_anchor=(0, -0.14), ncol=3, columnspacing=1.2, handlelength=1.6)
    _title(ax, "Crashes covered when complaints are handled by score vs. by arrival order",
           f"{int(summary['test_complaints']):,} complaints after the training period; crashes within 7 nights of the report.")
    return _save(fig, path)


def model_bars(metrics: pd.DataFrame, path: Path, target: str) -> Path:
    _style()
    names = {
        "gradient_boosted_trees": "Gradient-boosted trees",
        "logistic_regression": "Logistic regression",
        "priority_score_baseline": "Priority score (stage 6)",
        "trailing_count_only": "Last year's crash count only",
    }
    m = metrics.assign(name=metrics["model"].map(names)).sort_values("top10_lift")
    fig, ax = plt.subplots(figsize=(7.4, 0.55 * len(m) + 1.7))
    ax.barh(m["name"], m["top10_lift"], height=0.3, color=BLUE)
    ax.axvline(1.0, color=AXIS, lw=1.2)
    for yv, (_, r) in enumerate(m.iterrows()):
        ax.text(r["top10_lift"] + 0.05, yv, f"{r['top10_lift']:.1f}x   (PR area {r['auc_pr']:.3f}, ROC {r['auc_roc']:.2f})",
                va="center", color=INK2, fontsize=9)
    ax.set_xlim(0, float(m["top10_lift"].max()) * 1.75)
    ax.grid(axis="y", visible=False)
    ax.tick_params(axis="y", length=0)
    ax.set_xlabel("Lift in the top 10% of complaints (1.0 = no better than chance)")
    base = float(m["base_rate"].iloc[0]) * 100
    _title(ax, "How well each ranking finds complaints followed by a crash",
           f"Target: {target}. Base rate {base:.1f}% of test complaints.")
    return _save(fig, path)


# ---------------------------------------------------------------- map

def _hex_features(df: pd.DataFrame, value: str, ramp: list[str], digits: int) -> tuple[dict, list, str, str]:
    """GeoJSON hexagons coloured by quantile class of ``value``; returns (geojson, class colours, low, high).
    Lightest first, so darker hexagons are drawn on top where their outlines overlap at city zoom."""
    df = df.sort_values(value)
    v = df[value].to_numpy(dtype=float)
    edges = np.unique(np.quantile(v, np.linspace(0, 1, len(ramp) + 1)))
    if len(edges) < 2:
        edges = np.array([v.min(), v.max() + 1e-9])
    cls = np.clip(np.searchsorted(edges, v, side="right") - 1, 0, len(edges) - 2)
    colors = [ramp[int(round(i * (len(ramp) - 1) / max(len(edges) - 2, 1)))] for i in range(len(edges) - 1)]
    feats = []
    for (_, r), k in zip(df.iterrows(), cls):
        ring = [[round(lon, 5), round(lat, 5)] for lat, lon in h3.cell_to_boundary(r["cell"])]  # 5 decimals: about 1 m
        ring.append(ring[0])
        props = {"fill": colors[k], "score": f"{r['score']:.2f}",
                 "outage_nights": f"{r['outage_nights']:.0f}", "expected": f"{r['expected']:.2f}"}
        feats.append({"type": "Feature", "properties": props,
                      "geometry": {"type": "Polygon", "coordinates": [ring]}})
    return ({"type": "FeatureCollection", "features": feats}, colors,
            f"{edges[0]:,.{digits}f}", f"{edges[-1]:,.{digits}f}")


def _ordinal(m) -> str:
    n = int(m.group(1))
    end = "th" if 10 <= n % 100 <= 13 else {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return f"{n}{end} {m.group(2)}"


def _where(r) -> str:
    """Street corner or address the way New Yorkers say it ("Essex Street and Rivington Street", "8th Avenue")."""
    import re
    import string

    streets = [x for x in (r.get("intersection_street_1"), r.get("intersection_street_2")) if isinstance(x, str) and x]
    addr = r.get("incident_address")
    out = " and ".join(map(string.capwords, streets)) or (
        string.capwords(addr) if isinstance(addr, str) and addr else "Location not named")
    return re.sub(r"\b(\d+) (Street|Avenue|Road|Place|Drive|Terrace|Lane|Court|Walk)\b", _ordinal, out)


def _day(ts) -> str:
    ts = pd.Timestamp(ts)
    return f"{ts.day} {ts:%B %Y}"


def _and(xs: list[str]) -> str:
    return xs[0] if len(xs) == 1 else ", ".join(xs[:-1]) + " and " + xs[-1]


def _days(days: int) -> str:
    return f"{days:,} day{'' if days == 1 else 's'}"


def _score(v: float, note: str = "") -> str:
    return f"<dt>Score{note}</dt><dd><b>{v:.2f}</b> night crashes a year on this block and the 6 around it</dd>"


_COPY_ICON = (
    '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" aria-hidden="true">'
    '<rect x="5.5" y="5.5" width="8" height="8" rx="1.5"/><path d="M10.5 3.5v-1a1 1 0 0 0-1-1h-7a1 1 0 0 0-1 1v7a1 1 0 0 0 1 1h1"/></svg>')


def _popup(g: pd.DataFrame, n: int, shown: int, asof: str) -> str:
    """Popup for one place on the map: one report, or several reports at the same corner."""
    esc, f, k = html.escape, g.iloc[0], len(g)
    shared = k > 1 and g["score"].round(2).nunique() == 1  # same spot, same hexagon: normally one score
    sub = (f"311 complaint: <b>{esc(str(f['descriptor']).lower())}</b>" if k == 1
           else f"{k} open 311 complaints at this corner")
    both = " (same for both)" if k == 2 else f" (same for all {k})"
    out = [f'<div class="lo-pop"><h2>{esc(f["where"])}</h2><p class="lo-small">{sub}</p>']
    if shared:
        out.append(f"<dl class='lo-top'>{_score(f['score'], both)}</dl>")
    for _, r in g.iterrows():
        rank, line, days = int(r["rank_by_score"]), int(r["rank_by_arrival"]), int(r["days_open"])
        opened = (f"New: reported on {asof}, the last day of data" if days == 0
                  else f"{_days(days)} as of {asof} (reported {_day(r['created_ts'])})")
        kind = f" ({esc(str(r['descriptor']).lower())})" if k > 1 else ""
        key = esc(str(r["unique_key"]))
        out.append(
            f'<div class="lo-rank"><span class="lo-num">{rank}</span><span>Number <b>{rank:,}</b> on the fix-first list, '
            f'by score (top {shown:,} of {n:,} open reports)</span></div><dl>'
            f'<dt>Place in line if fixed in the order reported</dt><dd><b>{line:,}</b> of {n:,}</dd>'
            f'{"" if shared else _score(r["score"])}<dt>Open</dt><dd>{opened}</dd>'
            f'<dt>311 request number</dt><dd class="lo-key311"><span>{key}{kind}</span><button type="button" '
            f'class="lo-copy" data-copy="{key}" title="Copy" aria-label="Copy 311 request number {key}">{_COPY_ICON}</button></dd></dl>')
    return "".join(out) + "</div>"


_MAP_CSS = """
:root{--ink:#0b0b0b;--ink2:#4a4945;--line:#dedcd5;--soft:#f4f3ef;--focus:#1d5fd1}
.lo-panel{position:fixed;z-index:1000;top:12px;left:12px;width:348px;background:#fff;color:var(--ink);
 border-radius:14px;box-shadow:0 12px 32px rgba(11,11,11,.18),0 1px 3px rgba(11,11,11,.1);
 font:15px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
.lo-panel>summary{list-style:none;cursor:pointer;display:flex;align-items:center;gap:12px;padding:14px 16px;min-height:44px}
.lo-panel>summary::-webkit-details-marker{display:none}
.lo-title{flex:1}.lo-title small{display:block;font-size:13px;color:var(--ink2);font-weight:600}
.lo-title b{display:block;font-size:18px;line-height:1.25}
.lo-toggle{flex:none;border:1px solid var(--line);border-radius:999px;padding:8px 14px;font-size:14px;font-weight:600;background:var(--soft)}
.lo-panel[open] .lo-show,.lo-panel:not([open]) .lo-hide{display:none}
.lo-body{max-height:calc(100vh - 120px);overflow-y:auto;padding:0 16px}
.lo-body h3,.lo-body legend{font-size:15px;font-weight:700;margin:16px 0 6px;padding:0}
.lo-body p{margin:6px 0}
.lo-small{font-size:14px;color:var(--ink2)}
/* the key is a card as tall as the search, its two parts side by side; on a phone they stack */
.lo-legend{display:flex;align-items:center;gap:16px;height:52px;box-sizing:border-box;padding:0 20px;background:#fff;color:var(--ink);
 border-radius:12px;box-shadow:0 4px 14px rgba(11,11,11,.18);white-space:nowrap;
 font:12px/1.2 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
.lo-legend>div+div{width:270px;border-left:1px solid var(--line);padding-left:16px}  /* fits the longest layer name, so the key keeps its size */
.lo-legend p{margin:0 0 3px;font-weight:700;overflow:hidden;text-overflow:ellipsis}
/* the search is one rounded bar; its results open under it in the same card */
.lo-search{width:420px;max-width:calc(100vw - 84px);box-sizing:border-box;overflow:hidden;background:#fff;color:var(--ink);
 border:1px solid #8a887f;border-radius:26px;box-shadow:0 4px 14px rgba(11,11,11,.18);font:15px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
.lo-search:has(.lo-find:focus-visible){outline:3px solid var(--focus);outline-offset:2px}
.lo-search .lo-find{min-height:50px;font-size:17px;border:0;border-radius:0;padding:0 12px 0 46px;  /* 16px or more stops phones zooming in */
 background:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%234a4945' stroke-width='2.2' stroke-linecap='round'%3E%3Ccircle cx='10.5' cy='10.5' r='6.5'/%3E%3Cpath d='m20 20-4.8-4.8'/%3E%3C/svg%3E") 16px center/20px no-repeat}
.lo-search .lo-find:focus-visible{outline:none}
.lo-search p{margin:0;padding:8px 18px 4px;border-top:1px solid var(--line)}
.lo-search .lo-list{padding:0 8px 8px}
.lo-search .lo-list button{border:0;border-radius:12px;padding:6px 10px}
.lo-search p:empty,.lo-search ol:empty,.lo-done p,.lo-done .lo-list{display:none}
.lo-search p:has(+ ol:empty){padding-bottom:12px}
/* the key sits beside the search; Leaflet moves it under the search when the map is too narrow */
.lo-legend.leaflet-control{clear:none}
.leaflet-top.leaflet-left{max-width:calc(100% - 60px)}  /* keep clear of the zoom buttons top right */
.lo-bands{display:flex;gap:2px;min-width:210px}  /* room between the rank labels */
.lo-band{flex:1;display:flex;flex-direction:column;justify-content:center;gap:2px;padding:0;border:0;background:none;
 font:inherit;color:var(--ink2);cursor:pointer}
.lo-band span{display:block;height:8px}
.lo-band:first-child span{border-radius:4px 0 0 4px}.lo-band:last-child span{border-radius:0 4px 4px 0}
.lo-band:hover{color:var(--ink)}
.lo-band[aria-pressed=true]{color:var(--ink);font-weight:700}
.lo-solo .lo-band[aria-pressed=false]{opacity:.35}
.lo-num{flex:none;display:grid;place-items:center;box-sizing:border-box;width:30px;height:30px;padding:0;
 border-radius:50%;background:var(--ink);color:#fff;white-space:nowrap;font:700 13px/1 system-ui,-apple-system,"Segoe UI",sans-serif;
 justify-self:center}
.lo-body fieldset{border:0;margin:0;padding:0}
.lo-opt,.lo-check{display:flex;gap:10px;align-items:center;min-height:44px;padding:0 12px;margin-top:6px;
 border:1px solid var(--line);border-radius:10px;cursor:pointer;font-size:15px}
.lo-opt:has(input:checked){border:2px solid var(--ink);padding:0 11px;background:var(--soft);font-weight:600}
.lo-opt input,.lo-check input{flex:none;width:18px;height:18px;margin:0;accent-color:var(--ink)}
.lo-sw{flex:none;width:30px;height:14px;border-radius:4px}
.lo-bar{height:8px;border-radius:4px;margin:0 0 2px}
.lo-ends{display:flex;justify-content:space-between;gap:12px;color:var(--ink2)}
.lo-why{border-top:1px solid var(--line);margin-top:16px}
.lo-find{width:100%;box-sizing:border-box;min-height:44px;padding:0 12px;border:1px solid #8a887f;border-radius:10px;
 font:inherit;color:var(--ink);background:#fff}
.lo-sub>summary{list-style:none;cursor:pointer;font-weight:600;min-height:44px;display:flex;align-items:center;
 justify-content:space-between;padding:0 12px;margin-top:10px;border:1px solid var(--line);border-radius:10px}
.lo-sub>summary::-webkit-details-marker{display:none}
.lo-chev{width:9px;height:9px;border:solid currentColor;border-width:0 2px 2px 0;transform:rotate(45deg);margin:-4px 4px 0}
.lo-sub[open] .lo-chev{transform:rotate(225deg);margin-top:4px}
.lo-sub{margin-bottom:16px}
.lo-list{list-style:none;margin:0;padding:0}
.lo-list button{display:flex;gap:10px;align-items:center;width:100%;min-height:52px;padding:6px 4px;text-align:left;
 background:none;border:0;border-top:1px solid var(--line);font:inherit;font-size:14px;color:inherit;cursor:pointer}
.lo-list button:hover{background:var(--soft)}
[data-c="0"]{background:var(--c0)}[data-c="1"]{background:var(--c1)}[data-c="2"]{background:var(--c2)}
.lo-lhead{display:flex;justify-content:space-between;padding:10px 4px 4px;font-size:12px;font-weight:600;color:var(--ink2)}
.lo-what{flex:1;min-width:0}
.lo-sc{flex:none;font-weight:700;font-variant-numeric:tabular-nums}
.lo-vh{position:absolute;width:1px;height:1px;overflow:hidden;clip:rect(0 0 0 0);white-space:nowrap}
.lo-list small{display:block;color:var(--ink2);font-size:13px}
.lo-btn{display:flex;align-items:center;justify-content:center;text-align:center;padding:0 12px;min-height:44px;margin-top:8px;border-radius:10px;
 border:1px solid #8a887f;background:#fff;color:var(--ink)!important;font-weight:600;font-size:14px;text-decoration:none}
.lo-btn:hover{background:var(--soft)}
.lo-find::-webkit-search-cancel-button{-webkit-appearance:none;appearance:none;width:30px;height:30px;margin-right:-6px;cursor:pointer;
 border-radius:50%;background:var(--soft) url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24'%3E%3Cpath d='M6 6l12 12M18 6 6 18' stroke='%230b0b0b' stroke-width='2.6' stroke-linecap='round'/%3E%3C/svg%3E") center/18px no-repeat}
.lo-more{position:sticky;bottom:0;display:flex;justify-content:center;align-items:flex-end;height:84px;margin:-84px -16px 0;
 padding-bottom:6px;box-sizing:border-box;background:linear-gradient(rgba(255,255,255,0),#fff 34px);pointer-events:none}
.lo-more button{pointer-events:auto;display:flex;align-items:center;gap:10px;min-height:44px;padding:0 18px;border:1px solid var(--line);
 border-radius:999px;background:#fff;box-shadow:0 2px 10px rgba(11,11,11,.16);font:600 14px/1 system-ui,-apple-system,"Segoe UI",sans-serif;
 color:var(--ink);cursor:pointer}
.lo-end .lo-more{visibility:hidden}
.lo-panel :focus-visible,.leaflet-container :focus-visible{outline:3px solid var(--focus);outline-offset:2px}
.lo-find:focus-visible{outline-offset:0}
.leaflet-container:focus-visible{outline-offset:-4px}
.lo-panel>summary:focus-visible{outline-offset:-3px;border-radius:14px}
.leaflet-bar{border:0!important;border-radius:10px!important;overflow:hidden;box-shadow:0 4px 14px rgba(11,11,11,.18)!important}
.leaflet-bar a{width:40px!important;height:40px!important;line-height:40px!important;font-size:22px!important;color:var(--ink)!important}
.leaflet-control-attribution{font-size:11px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:calc(100vw - 20px)}
.leaflet-popup-content-wrapper{border-radius:14px;box-shadow:0 12px 32px rgba(11,11,11,.22)}
.leaflet-popup-content{margin:16px 18px 14px;font:14px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif;color:var(--ink)}
.leaflet-container .leaflet-popup a.leaflet-popup-close-button{top:8px;right:8px;width:36px;height:36px;border-radius:50%;
 background:var(--soft);color:var(--ink);font:400 28px/34px system-ui,sans-serif}
.leaflet-container .leaflet-popup a.leaflet-popup-close-button:hover{background:var(--line)}
.leaflet-tooltip{font:14px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif;color:var(--ink);border-radius:8px}
.lo-pop h2{font-size:17px;font-weight:700;line-height:1.3;margin:0 40px 2px 0}
.leaflet-popup-content:focus{outline:none}
.lo-pop .lo-small{margin:0 0 10px;font-size:13px}
.lo-pop dl{margin:0}.lo-pop dt{font-size:13px;font-weight:400;color:var(--ink2);margin-top:8px}.lo-pop dd{margin:0}
.lo-pop .lo-top{margin-bottom:12px}
.lo-pop .lo-rank{display:flex;gap:10px;align-items:center;background:var(--soft);border-radius:10px;padding:8px 10px;margin-bottom:2px}
.lo-pop dl+.lo-rank{margin-top:16px}
.leaflet-tooltip.lo-tip{white-space:normal;width:290px;padding:12px 14px;border:0;border-radius:12px;box-shadow:0 8px 24px rgba(11,11,11,.22)}
.lo-z{padding:8px 0}.lo-z:first-child{padding-top:0}.lo-z:last-child{padding-bottom:0}.lo-z+.lo-z{border-top:1px solid var(--line)}
.lo-z h2{font-size:13px;font-weight:700;color:var(--z);margin:0 0 2px}
.lo-blk .lo-z p{margin:0;font-size:13px;color:var(--ink2)}.lo-z b{font-size:16px;color:var(--ink)}
.leaflet-popup .lo-z:first-child{margin-right:34px}
.lo-key311{display:flex;align-items:center;gap:10px;flex-wrap:wrap}
.lo-copy{position:relative;display:inline-flex;align-items:center;cursor:pointer;border:0;background:none;padding:0;border-radius:4px;
 color:var(--ink2);font:600 13px/1 system-ui,-apple-system,"Segoe UI",sans-serif}
.lo-copy::after{content:"";position:absolute;inset:-12px}  /* bare icon, bigger tap area */
.lo-copy:hover{color:var(--ink)}
@media (min-width:641px){  /* a sidebar a quarter of the screen wide, flush to the edges; the map takes the rest */
 :root{--side:clamp(320px,25vw,480px)}
 .lo-panel{top:0;left:0;bottom:0;width:var(--side);border-radius:0;box-shadow:none;border-right:1px solid var(--line)}
 .lo-panel>summary{cursor:default}
 .lo-toggle{display:none}
 .lo-body{max-height:calc(100vh - var(--head,88px))}
 .folium-map{left:var(--side)!important;width:calc(100% - var(--side))!important}
 .lo-search{width:clamp(260px,calc(100vw - var(--side) - 650px),420px)}  /* narrower before the key has to drop under it */
}
@media (max-width:640px){
 .lo-panel{top:auto;left:8px;right:8px;bottom:24px;width:auto}
 .lo-body{max-height:40vh;display:flex;flex-direction:column}
 .lo-body>*{flex:none}
 .lo-keybox{order:-1}  /* the phone button says "Show options", so those come first there */
 .lo-legend{display:block;width:240px;height:auto;padding:10px 14px 8px;white-space:normal}
 .lo-legend>div+div{width:auto;border:0;padding:8px 0 0}
 .lo-band{min-height:44px}  /* a finger-sized target */
 .lo-more{height:68px;margin-top:-68px;background:linear-gradient(rgba(255,255,255,0),#fff 18px)}
 .lo-title b{font-size:16px}
 .leaflet-bar a{width:44px!important;height:44px!important;line-height:44px!important}
 .leaflet-container .leaflet-popup a.leaflet-popup-close-button{width:44px;height:44px;top:4px;right:4px;font-size:32px;line-height:42px}
}
"""

# Wires the panel to the folium layers; CFG is filled in from Python.
_MAP_JS = """
document.addEventListener("DOMContentLoaded", () => {
  const map = window[CFG.map], panel = document.getElementById("lo-panel"), small = matchMedia("(max-width: 640px)");
  const $ = id => document.getElementById(id), body = panel.querySelector(".lo-body"), box = $("lo-dots"), legend = $("lo-legend");
  // the search and the key float top left, side by side, or the key under the search where there is no room
  const search = $("lo-search"), float = (el, position) => {
    L.DomEvent.disableClickPropagation(el); L.DomEvent.disableScrollPropagation(el);
    new (L.Control.extend({onAdd: () => el}))({position}).addTo(map);
  };
  float(search, "topleft"); float(legend, "topleft");
  document.body.prepend(panel);  // first in the tab order, before the map
  if (small.matches) panel.open = false;
  map.getContainer().setAttribute("aria-label", "Map of open streetlight reports in New York City");
  map.getRenderer(L.circleMarker([0, 0])).options.tolerance = small.matches ? 8 : 4;  // easier to hit a small dot
  const layers = CFG.layers.map(l => Object.assign({}, l, {fg: window[l.fg], gj: window[l.gj]}));
  let cur = 0, hexW = 0.6, hexOp = 0.75;
  layers.forEach(l => { const base = l.gj.options.style;
    l.gj.options.style = f => Object.assign(base(f), {weight: hexW, fillOpacity: hexOp}); });

  // the desktop sidebar always stays open; its height sets how tall the scrolling part can be
  const head = () => panel.style.setProperty("--head", panel.querySelector("summary").offsetHeight + "px");
  if (!small.matches) { const sm = panel.querySelector("summary"); sm.tabIndex = -1; sm.addEventListener("click", e => e.preventDefault()); }
  head(); addEventListener("resize", head);

  // Tooltips open on the side of the pointer with room, so none runs off the map.
  // shortcut: wraps Leaflet 1.9's private Tooltip._setPosition; recheck if folium moves to Leaflet 2.
  const place = L.Tooltip.prototype._setPosition;
  L.Tooltip.prototype._setPosition = function (pos) {
    const c = map.layerPointToContainerPoint(pos), size = map.getSize();
    const w = this._container.offsetWidth, h = this._container.offsetHeight;
    const right = size.x - c.x - 24 >= w || size.x - c.x > c.x;
    this.options.direction = right ? "right" : "left";
    this.options.offset = [right ? 14 : -14, Math.min(Math.max(0, 8 + h / 2 - c.y), size.y - 8 - h / 2 - c.y)];
    return place.call(this, pos);
  };

  // keep popups clear of the zoom buttons, and on a phone of the panel at the bottom
  const padTL = small.matches ? [8, 220] : [12, 130], padBR = small.matches ? [8, 110] : [12, 40];  // and of the key
  // one hexagon's three numbers, split by thin lines, each label in its layer's colour
  const block = p => '<div class="lo-pop lo-blk">' + layers.map(l =>
    '<div class="lo-z" style="--z:' + l.ink + '"><h2>' + l.name + "</h2><p><b>"
    + p[l.col] + "</b> " + l.hint + "</p></div>").join("") + "</div>";
  layers.forEach(l => small.matches
    ? l.gj.on("click", e => L.popup({maxWidth: 280, autoPanPaddingTopLeft: padTL, autoPanPaddingBottomRight: padBR})
        .setLatLng(e.latlng).setContent(block(e.layer.feature.properties)).openOn(map))  // no hover on a phone
    : l.gj.bindTooltip(x => block(x.feature.properties), {sticky: true, className: "lo-tip", opacity: 0.97}));

  const dots = L.featureGroup().addTo(map), byRank = {};
  CFG.stops.slice().reverse().forEach(d => {  // drawn last = on top, so the highest ranks sit above the rest
    d.label = "Ranked " + d.n.replace(/, (?=[^,]*$)/, " and ") + ": " + d.name + (d.k > 1 ? " (" + d.k + " reports at this corner)" : "");
    const mk = L.circleMarker(d.ll, {radius: 4, color: "#fff", weight: 1.5, fillOpacity: 1});
    mk.c = d.c;  // rank group: 0 = the top corners, 1 and 2 further down the list
    mk.bindPopup(d.html, {maxWidth: 300, maxHeight: d.k > 2 ? 420 : null,
                          autoPanPaddingTopLeft: padTL, autoPanPaddingBottomRight: padBR}).addTo(dots);
    if (!small.matches) mk.bindTooltip(d.label + ". Select for details");
    d.n.split(", ").forEach(x => { byRank[x] = mk; }); d.mk = mk;
  });
  map.on("popupopen", e => { const c = e.popup.getElement().querySelector(".leaflet-popup-content");
    c.tabIndex = -1; c.focus({preventScroll: true}); });

  function zoomStyle() {  // hexagons get a thick outline when zoomed out, so the pattern shows at city scale
    const z = map.getZoom(), l = layers[cur];
    hexW = z < 11 ? 3.5 : z < 12 ? 2.5 : z < 13 ? 1.5 : 0.6;
    hexOp = z < 15 ? 0.75 : z < 16 ? 0.6 : 0.5;  // street names sit in the base map, so lighter close up
    l.gj.setStyle(l.gj.options.style);
    // the key fades with the blocks: the same see-through colour over the base map's grey
    const fade = z < 15 ? 0 : 1 - hexOp, veil = "linear-gradient(rgba(239,239,239," + fade + "),rgba(239,239,239," + fade + ")),";
    $("lo-bar").style.background = veil + l.bar; $("lo-pale").hidden = !fade;
    const r = z < 12 ? 3 : z < 14 ? 4.5 : z < 16 ? 6 : 8;
    CFG.stops.forEach(d => d.mk.setRadius(d.c ? r : r + 2.5));  // filtered-out dots too, so they come back right
  }
  function show(i) {
    const l = layers[i];
    layers.forEach((x, j) => j === i ? map.addLayer(x.fg) : map.removeLayer(x.fg));
    cur = i; zoomStyle(); dots.bringToFront();
    CFG.stops.forEach(d => d.mk.setStyle({fillColor: l.dots[d.c]}));  // dots in a colour that stands out from these blocks
    l.dots.forEach((c, j) => document.body.style.setProperty("--c" + j, c));  // dot colours, for the key and the list
    $("lo-low").textContent = l.low; $("lo-high").textContent = l.high;
    $("lo-note").textContent = l.note; $("lo-what").textContent = l.what;
  }
  panel.querySelectorAll("input[name=lo-layer]").forEach(el => el.addEventListener("change", () => show(+el.value)));
  box.addEventListener("change", () => { box.checked ? dots.addTo(map) : dots.remove(); });
  // a rank class in the key shows only its dots; the same class again, or a dot picked from a list, shows them all
  let solo = null;
  const bands = legend.querySelector(".lo-bands"), only = c => {
    solo = c;
    if (!box.checked) { box.checked = true; dots.addTo(map); }
    dots.clearLayers();  // then add back in the first draw's order, so the top ranks stay on top
    CFG.stops.slice().reverse().forEach(d => { if (solo === null || d.c === solo) dots.addLayer(d.mk); });
    bands.classList.toggle("lo-solo", solo !== null);
    bands.querySelectorAll("[data-band]").forEach(b => b.setAttribute("aria-pressed", +b.dataset.band === solo));
  };
  bands.addEventListener("click", e => { const b = e.target.closest("[data-band]"); if (b) only(+b.dataset.band === solo ? null : +b.dataset.band); });
  window.loOpen = r => {
    const mk = byRank[r];
    only(dots.hasLayer(mk) ? solo : null);
    map.setView(mk.getLatLng(), Math.max(map.getZoom(), 16), {animate: false});
    mk.openPopup();
  };
  const pick = e => {
    const b = e.target.closest("[data-rank]"); if (!b) return;
    if (small.matches) panel.open = false;
    search.classList.toggle("lo-done", search.contains(b));  // fold the results away so they do not cover the popup
    window.loOpen(+b.dataset.rank);
  };
  panel.addEventListener("click", pick); search.addEventListener("click", pick);
  document.addEventListener("click", e => {
    const cb = e.target.closest("[data-copy]");
    if (cb) {  // copy the 311 number; if the browser blocks it, select it for Ctrl+C
      const said = t => { cb.textContent = t; };
      (navigator.clipboard ? navigator.clipboard.writeText(cb.dataset.copy) : Promise.reject()).then(() => said("Copied"),
        () => { getSelection().selectAllChildren(cb.previousSibling); said("Selected, press Ctrl+C"); });
    }
  });

  // find a street among the listed reports ("essex st", "w 43rd", "8 ave")
  const words = s => s.toLowerCase().replace(/(\\d+)(st|nd|rd|th)\\b/g, "$1").match(/[a-z0-9]+/g) || [];
  const esc = s => s.replace(/[&<>"]/g, c => "&#" + c.charCodeAt(0) + ";"), find = $("lo-find");
  // back to searching: close the open details, so the results do not drop over them
  find.addEventListener("focus", () => { if (find.value) map.closePopup(); search.classList.remove("lo-done"); });
  find.addEventListener("keydown", e => {  // Enter opens the first result, Down arrow steps into the list
    const b = $("lo-found").querySelector("button");
    if (b && e.key === "Enter") b.click();
    if (b && e.key === "ArrowDown") { e.preventDefault(); b.focus(); }
  });
  find.addEventListener("input", () => {
    search.classList.remove("lo-done"); map.closePopup();
    const q = words(find.value);
    const hits = !q.length ? [] : CFG.stops.filter(d => { const w = words(d.place); return q.every(x => w.some(y => y.startsWith(x))); })
      .flatMap(d => d.n.split(", ").map(r => ({r: +r, place: d.place}))).sort((a, b) => a.r - b.r);  // one row per report
    $("lo-count").textContent = !q.length ? "" : !hits.length ? "No open report in the top " + CFG.shown + " on that street."
      : hits.length + (hits.length === 1 ? " report found." : " reports found.") + (hits.length > 6 ? " First 6 shown, add a cross street to narrow it." : "");
    $("lo-found").innerHTML = hits.slice(0, 6).map(h => '<li><button type="button" data-rank="' + h.r + '"><span class="lo-num">'
      + h.r + "</span><span><b>" + esc(h.place) + "</b></span></button></li>").join("");
  });

  // a "More below" button while the panel has more to scroll
  const end = () => panel.classList.toggle("lo-end", body.scrollTop + body.clientHeight >= body.scrollHeight - 8);
  body.addEventListener("scroll", end); panel.addEventListener("toggle", end, true);
  addEventListener("resize", end);
  $("lo-more").addEventListener("click", () => body.scrollBy({top: body.clientHeight * 0.7, behavior: "smooth"}));

  map.on("zoomend", zoomStyle);
  map.getContainer().addEventListener("keydown", e => { if (e.key === "Escape") map.closePopup(); });
  if (small.matches) map.setView(L.latLngBounds(CFG.bounds).getCenter(), 11);
  else map.fitBounds(CFG.bounds, {padding: [12, 12]});
  show(0); end();
});
"""

TOP_PINS = 20  # numbered corners on the map and in the list


def build_map(cells: pd.DataFrame, open_ranked: pd.DataFrame, path: Path, top_cells: int = 3000,
              top_markers: int = 400, capture: dict | None = None) -> Path:
    """cells: cell, score (night pedestrian crashes per year in the footprint), outage_nights (per year),
    expected = score * outage_nights / 365 (crashes per year expected to fall on outage nights).
    capture: the score_summary row (score_top10, arrival_top10); without it the panel skips the test numbers."""
    from urllib.parse import quote

    import folium

    n = len(open_ranked)
    # days_open counts to the last day of data, so this is the date the open list was taken
    asof = _day((pd.to_datetime(open_ranked["created_ts"]).dt.normalize()
                 + pd.to_timedelta(open_ranked["days_open"], unit="D")).max())
    # A calm grey map with place names drawn above the hexagons. Esri loads from disk; OSM's own tile
    # servers block pages with no Referer and CARTO now needs a key.
    m = folium.Map(location=[40.73, -73.94], zoom_start=11, tiles=None, prefer_canvas=True,
                   zoom_control="topright", max_zoom=18)
    esri = "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_{}/MapServer/tile/{{z}}/{{y}}/{{x}}"
    credit = "Tiles &copy; Esri, HERE, Garmin, &copy; OpenStreetMap contributors"
    folium.TileLayer(esri.format("Base"), attr=credit, max_native_zoom=16, max_zoom=18, control=False).add_to(m)
    folium.map.CustomPane("labels", z_index=450).add_to(m)
    folium.TileLayer(esri.format("Reference"), attr=credit, max_native_zoom=16, max_zoom=18, control=False,
                     pane="labels").add_to(m)

    # The score layer comes first, so on load the colours tell the same story as the ranked dots.
    # (name, column, ramp, unit, digits, key word, note under the cards, hint in the hover box)
    # dots in a hue far from the blocks under them: orange over blue or violet, blue over orange
    warm, cool = [ORANGE_RAMP[i] for i in (6, 4, 2)], [BLUE_RAMP[i] for i in (6, 4, 2)]  # darker = higher on the list
    layers = [
        ("Crash risk (the score)", "score", BLUE_RAMP, "night crashes a year", 2, "crash risk (the score)",
         # shortcut: "2020 to 2024" is typed in; pass the years in if train_end in conf changes
         "Night crashes a year on the block and the 6 around it: after dark, a vehicle hit someone on foot "
         "(average of 2020 to 2024). The dots are ranked by this.",
         "night crashes a year on this block and the 6 around it"),
        ("Lamp outages", "outage_nights", ORANGE_RAMP, "nights a year", 0, "lamp outages",
         "Nights a year a streetlight on the block was reported out to 311.",
         "nights a year a lamp here was reported out to 311"),
        ("Crashes during outages (estimate)", "expected", VIOLET_RAMP, "night crashes a year", 2,
         "crashes during outages (estimate)",
         "About how many of the score's night crashes a year fall on nights a lamp here is reported out: "
         "score times lamp-out nights, divided by 365. An estimate, and smaller than the score.",
         "night crashes a year on nights a lamp here was reported out"),
    ]
    js_layers, radios = [], []
    for i, (name, col, ramp, unit, digits, what, note, hint) in enumerate(layers):
        top = cells.nlargest(top_cells, col)
        top = top[top[col] > 0]
        # the palest step is dropped: it almost vanishes on the grey map
        gj, colors, low, high = _hex_features(top, col, ramp[1:], digits)
        fg = folium.FeatureGroup(name=name, show=i == 0)
        g = folium.GeoJson(
            gj,
            style_function=lambda f: {"fillColor": f["properties"]["fill"], "color": f["properties"]["fill"],
                                      "weight": 0.6, "fillOpacity": 0.75},
            highlight_function=lambda f: {"weight": 2, "color": INK, "fillOpacity": 0.9},
        ).add_to(fg)
        fg.add_to(m)
        bar = f"linear-gradient(to right,{','.join(colors)})"
        js_layers.append({"fg": fg.get_name(), "gj": g.get_name(), "bar": bar, "low": low,
                          "high": f"{high} {unit}", "what": what, "note": note, "name": name, "col": col,
                          "hint": hint, "ink": ramp[5], "dots": cool if ramp is ORANGE_RAMP else warm})
        radios.append(f'<label class="lo-opt"><input type="radio" name="lo-layer" value="{i}"'
                      f'{" checked" if i == 0 else ""}><span class="lo-sw" style="background:{bar}"></span>{name}</label>')

    top = open_ranked.nsmallest(top_markers, "rank_by_score").copy()
    top["where"] = [_where(r) for _, r in top.iterrows()]
    # Reports at the same corner share exact coordinates: draw them as one stop, so no pin hides another.
    top["at"] = top["lat"].round(6).astype(str) + "," + top["lon"].round(6).astype(str)
    groups = [g for _, g in top.groupby("at", sort=False)]  # in rank order of each corner's best report
    first = [str(int(g["rank_by_score"].iloc[0])) for g in groups]
    lat, lon = (np.array([float(g[c].iloc[0]) for g in groups]) for c in ("lat", "lon"))
    y, x = lat * 110_540, lon * 111_320 * np.cos(np.radians(40.7))
    close = np.hypot(x[:, None] - x, y[:, None] - y) < 150  # metres; nearby stops one crew could take together
    np.fill_diagonal(close, False)
    stops, rows, near_csv = [], {}, {}
    for i, g in enumerate(groups):
        f, k, ranks = g.iloc[0], len(g), [str(v) for v in g["rank_by_score"]]
        boro = f["borough"].title() if isinstance(f["borough"], str) else ""
        place = ", ".join(v for v in (f["where"], boro) if v)
        near_csv[f["at"]] = _and([first[j] for j in np.flatnonzero(close[i])]) if close[i].any() else ""
        stops.append({"r": int(ranks[0]), "n": ", ".join(ranks), "k": k, "c": 0 if int(ranks[0]) <= TOP_PINS else 1 if int(ranks[0]) <= 100 else 2,
                      "name": f["where"],
                      "place": place, "ll": [round(float(f["lat"]), 6), round(float(f["lon"]), 6)],
                      "html": _popup(g, n, len(top), asof)})
        for _, r in g.iterrows():  # one list row per report, even when two share a corner
            rank, d = int(r["rank_by_score"]), int(r["days_open"])
            if rank > TOP_PINS:
                continue
            bits = ", ".join(b for b in (boro, "new on snapshot day" if d == 0 else f"open {_days(d)}") if b)
            rows[rank] = (f'<li><button type="button" data-rank="{rank}"><span class="lo-num" data-c="0">{rank}</span>'
                          f'<span class="lo-what"><b>{html.escape(f["where"])}</b><small>{html.escape(bits[:1].upper() + bits[1:])}</small></span>'
                          f'<span class="lo-sc">{r["score"]:.2f}<span class="lo-vh"> night crashes a year</span></span></button></li>')
    items = [rows[k] for k in sorted(rows)]
    size = top.groupby("at")["at"].transform("size")
    csv = pd.DataFrame({
        "rank_by_score": top["rank_by_score"], "place_if_fixed_in_order_reported": top["rank_by_arrival"],
        "location": top["where"], "borough": top["borough"], "reports_at_this_corner": size,
        "same_corner_numbers": top["at"].map(dict(zip((g["at"].iloc[0] for g in groups), (s["n"] for s in stops)))),
        "within_150m_of_numbers": top["at"].map(near_csv),
        "311_request": top["unique_key"], "reported": pd.to_datetime(top["created_ts"]).dt.date,
        "days_open": top["days_open"], "score_night_crashes_a_year": top["score"].round(2),
        "lat": top["lat"], "lon": top["lon"],
    }).to_csv(index=False)

    shown, pins = len(top), len(items)
    bands = ""  # the dot bar: one button per rank band; a corner takes the colour of its best rank
    last = int(top["rank_by_score"].max())
    for c, (lo, hi) in enumerate(((1, TOP_PINS), (TOP_PINS + 1, 100), (101, last))):
        if any(st["c"] == c for st in stops):
            bands += (f'<button type="button" class="lo-band" data-band="{c}" aria-pressed="false">'
                      f'<span data-c="{c}"></span>{lo:,} to {min(hi, last):,}</button>')

    test = ""
    if capture and capture.get("arrival_top10"):
        sc, ar = capture["score_top10"], capture["arrival_top10"]
        test = f"""<p>Fixing by score first reaches places with about <b>{round(sc / ar)} times as many</b> night crashes as
    fixing in the order reported (first come, first served).</p>
   <p class="lo-small">In a test on past reports, the top 10% by score were near <b>{sc:.0%}</b> of the next week's
    night crashes near reports. The first 10% in the order reported were near only <b>{ar:.0%}</b>.</p>"""
    panel = f"""
<details class="lo-panel" id="lo-panel" open>
 <summary><span class="lo-title"><small>Lights Out, New York City</small><b>Which broken streetlights to fix first</b></span>
  <span class="lo-toggle"><span class="lo-show">Show options</span><span class="lo-hide">Hide</span></span></summary>
 <div class="lo-body">
  <p class="lo-small">Snapshot: <b>{asof}</b><br><b>{n:,}</b> open 311 streetlight complaints</p>
  <div class="lo-keybox">
  <label class="lo-check"><input type="checkbox" id="lo-dots" checked>Show the broken lamps</label>
  <fieldset><legend>Colour the blocks by</legend>{"".join(radios)}</fieldset>
  <p class="lo-small"><span id="lo-note"></span> Each hexagon is about one block.
   <span id="lo-pale" hidden>Colours look paler when zoomed in, so you can read the street names.</span></p></div>
  <div class="lo-why"><h3>Key findings</h3>
   {test}
   <p><b>Will a repair prevent crashes?</b> Not proven. So this list puts repairs where a dark street affects the
    most people on foot.</p>
   <p class="lo-small">Darkness matters: crashes with people on foot from 5 to 7 pm nearly double in winter, when it
    is dark then. But nights with a lamp reported out showed no clear rise in crashes nearby.</p>
  </div>
  <details class="lo-sub"><summary>Top {pins} list<span class="lo-chev" aria-hidden="true"></span></summary>
   <div class="lo-lhead" aria-hidden="true"><span>Place</span><span>Night crashes a year</span></div>
   <ol class="lo-list">{"".join(items)}</ol>
   <a class="lo-btn" download="lights-out-top-{shown}.csv" href="data:text/csv;charset=utf-8,{quote(csv)}">
    Download all {shown} (CSV spreadsheet)</a></details>
  <div class="lo-more"><button type="button" id="lo-more" tabindex="-1" aria-hidden="true">More below<span class="lo-chev" aria-hidden="true"></span></button></div>
 </div>
</details>
<div class="lo-search" id="lo-search" role="search">
 <input class="lo-find" id="lo-find" type="search" placeholder="Search a street name"
  aria-label="Find a street on the fix-first list" autocomplete="off">
 <p class="lo-small" id="lo-count" aria-live="polite"></p>
 <ol class="lo-list" id="lo-found"></ol>
</div>
<div class="lo-legend" id="lo-legend" role="region" aria-label="Map key">
 <div><p>Dots: fix-first rank</p>
  <div class="lo-bands" role="group" aria-label="Show only the dots ranked">{bands}</div></div>
 <div><p>Blocks: <span id="lo-what"></span></p>
  <div class="lo-bar" id="lo-bar" aria-hidden="true"></div>
  <div class="lo-ends"><span id="lo-low"></span><span id="lo-high"></span></div></div>
</div>"""
    cfg = json.dumps({"map": m.get_name(), "layers": js_layers, "stops": stops, "shown": shown,
                      "bounds": [[float(top["lat"].min()), float(top["lon"].min())],
                                 [float(top["lat"].max()), float(top["lon"].max())]]}).replace("</", "<\\/")
    root = m.get_root()
    root.header.add_child(folium.Element("<style>{% raw %}" + _MAP_CSS + "{% endraw %}</style>"))
    root.html.add_child(folium.Element("{% raw %}" + panel + "{% endraw %}"))
    root.html.add_child(folium.Element(
        "<script>{% raw %}const CFG = " + cfg + ";" + _MAP_JS + "{% endraw %}</script>"))
    path.parent.mkdir(parents=True, exist_ok=True)
    m.save(str(path))
    return path


def dump_table(df: pd.DataFrame, path: Path) -> Path:
    """Table twin of a figure, so every plotted value is also available as numbers."""
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)
    return path


def dump_json(obj: dict, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, default=str))
    return path
