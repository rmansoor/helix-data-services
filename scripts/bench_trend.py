#!/usr/bin/env python3
"""Nightly workloads W1-W9 (CWDI-514): append one run to the trend history and write a summary and a chart.

Standard library only. Usage:
  bench_trend.py --run result.json [--history previous/history.json] --out DIR

Writes DIR/history.json (the last 180 runs), DIR/summary.md and DIR/trend.svg. The headline of each workload is the
metric of its first target; the summary compares it with the previous run and the median of the last 7.
"""
import argparse
import html
import json
import os
import statistics

KEEP = 180


def load(path):
    if path and os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    return []


def headline(w):
    targets = w.get("targets") or []
    if not targets:
        return None, None
    m = targets[0]["metric"]
    v = (w.get("metrics") or {}).get(m)
    return m, v


def series(history, wid, metric=None):
    """The headline values of one workload, oldest first; only runs whose headline is `metric` (the latest's)."""
    if metric is None:
        for run in reversed(history):
            for w in run.get("workloads", []):
                if w.get("id") == wid and not w.get("skipped"):
                    metric = headline(w)[0]
                    break
            if metric:
                break
    out = []
    for run in history:
        for w in run.get("workloads", []):
            if w.get("id") == wid and not w.get("skipped"):
                m, v = headline(w)
                if m == metric and isinstance(v, (int, float)):
                    out.append((run.get("at", ""), m, float(v), bool(w.get("pass"))))
    return out


def fmt(v):
    if v is None:
        return "-"
    if isinstance(v, float):
        return f"{v:,.3f}".rstrip("0").rstrip(".")
    return f"{v:,}" if isinstance(v, int) else str(v)


def summary(history):
    run = history[-1]
    ok = all(w.get("pass") for w in run.get("workloads", []))
    lines = [
        f"## Helix Data Services nightly workloads: {'all targets met' if ok else 'TARGET MISSED'}",
        "",
        f"Run {run.get('at', '')}, commit `{run.get('commit', '')[:10]}`, {run.get('bigRows', 0):,} / "
        f"{run.get('smallRows', 0):,} rows, {run.get('cpus', '?')} CPUs. History: {len(history)} runs.",
        "",
        "| Workload | Result | Headline | Now | Previous | Median of last 7 | Target |",
        "|---|---|---|---|---|---|---|",
    ]
    for w in run.get("workloads", []):
        wid = w.get("id")
        if w.get("skipped"):
            lines.append(f"| {wid} {w.get('name', '')} | skipped | | | | | {w.get('note', '')} |")
            continue
        m, v = headline(w)
        s = series(history, wid, m)
        prev = s[-2][2] if len(s) >= 2 else None
        last7 = [x[2] for x in s[-7:]]
        med = statistics.median(last7) if last7 else None
        t = (w.get("targets") or [{}])[0]
        result = "pass" if w.get("pass") else "**FAIL**: " + "; ".join(w.get("failed", []))
        lines.append(f"| {wid} {w.get('name', '')} | {result} | {m or '-'} | {fmt(v)} | {fmt(prev)} | {fmt(med)} | "
                     f"{t.get('op', '')} {fmt(t.get('limit'))} |")
    lines += ["", "Notes:"]
    for w in run.get("workloads", []):
        if w.get("note"):
            lines.append(f"- {w.get('id')}: {w['note']}")
    return "\n".join(lines) + "\n"


def chart(history):
    ids = []
    for run in history:
        for w in run.get("workloads", []):
            if w.get("id") not in ids and not w.get("skipped"):
                ids.append(w.get("id"))
    ids.sort()
    cell_w, cell_h, pad = 300, 120, 30
    cols = 3
    rows = (len(ids) + cols - 1) // cols
    width, height = cols * cell_w, rows * cell_h
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
             f'viewBox="0 0 {width} {height}" font-family="system-ui,sans-serif" font-size="11">',
             f'<rect width="{width}" height="{height}" fill="#fff"/>']
    for i, wid in enumerate(ids):
        x0, y0 = (i % cols) * cell_w, (i // cols) * cell_h
        s = series(history, wid)
        title = f"{wid} {s[-1][1]}" if s else wid
        parts.append(f'<text x="{x0 + 8}" y="{y0 + 16}" fill="#222">{html.escape(title)}</text>')
        if not s:
            continue
        vals = [v for _, _, v, _ in s]
        lo, hi = min(vals), max(vals)
        span = (hi - lo) or (abs(hi) or 1)
        pw, ph = cell_w - 2 * pad, cell_h - 2 * pad
        pts = []
        for k, (_, _, v, ok) in enumerate(s):
            x = x0 + pad + (pw * k / max(1, len(s) - 1))
            y = y0 + pad + ph - ph * (v - lo) / span
            pts.append((x, y, ok))
        parts.append('<polyline fill="none" stroke="#2563eb" stroke-width="1.5" points="'
                     + " ".join(f"{x:.1f},{y:.1f}" for x, y, _ in pts) + '"/>')
        for x, y, ok in pts:
            parts.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="2.5" fill="{"#2563eb" if ok else "#dc2626"}"/>')
        parts.append(f'<text x="{x0 + 8}" y="{y0 + cell_h - 8}" fill="#666">last {fmt(vals[-1])} '
                     f'(min {fmt(lo)}, max {fmt(hi)}, {len(vals)} runs)</text>')
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--history")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    history = load(a.history)
    with open(a.run, encoding="utf-8") as f:
        history.append(json.load(f))
    history = history[-KEEP:]
    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, "history.json"), "w", encoding="utf-8") as f:
        json.dump(history, f, indent=1)
    with open(os.path.join(a.out, "summary.md"), "w", encoding="utf-8") as f:
        f.write(summary(history))
    with open(os.path.join(a.out, "trend.svg"), "w", encoding="utf-8") as f:
        f.write(chart(history))


if __name__ == "__main__":
    main()
