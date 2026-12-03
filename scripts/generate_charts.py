#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# ///
"""Generate clean, deterministic SVG benchmark charts for README.md from verified results."""

from __future__ import annotations

import math
from pathlib import Path

OUT_DIR = Path(__file__).resolve().parent.parent / "docs" / "assets"

# Verified 5-run medians on .data/medium (50,016 spans, 1.27 GB raw, 20 ms S3 RTT), all engines
# measured on one machine: 4-vCPU Intel Xeon 2.1 GHz / 16 GB cloud VM, VersityGW S3 + Postgres 16,
# DuckDB 2.0.1, Zenith dd0c71a (+ a one-line FTS temp-dir race fix so compaction completes).
# Sources: .data/results/kura_5x.json, .data/results/baselines_5x.json.
ENGINES = [
    ("kura", "Kura", "#0F766E"),
    ("parquet", "DuckDB Parquet", "#475569"),
    ("vortex", "DuckDB Vortex", "#94A3B8"),
    ("zenith", "Zenith", "#D97706"),
]

COLD_MS = [
    ("Trace Load (9 spans)", {"kura": 84.2, "parquet": 234.7, "vortex": 142.6, "zenith": 2973.7}),
    ("Metadata Filter (top-50)", {"kura": 36.9, "parquet": 948.1, "vortex": 358.7, "zenith": 3063.5}),
    ("FTS Count by Agent", {"kura": 108.5, "parquet": 1366.6, "vortex": 1630.6, "zenith": 3544.2}),
    ("Thread Reconstruct (135)", {"kura": 104.2, "parquet": 286.4, "vortex": 171.3, "zenith": 3102.7}),
]

WARM_MS = [
    ("Trace Load (9 spans)", {"kura": 29.18, "parquet": 68.61, "vortex": 128.61, "zenith": 5.00}),
    ("Metadata Filter (top-50)", {"kura": 1.09, "parquet": 80.32, "vortex": 354.79, "zenith": 9.35}),
    ("FTS Count by Agent", {"kura": 2.85, "parquet": 1109.82, "vortex": 1586.32, "zenith": 4.56}),
    ("Thread Reconstruct (135)", {"kura": 49.63, "parquet": 111.56, "vortex": 150.11, "zenith": 36.18}),
]

# Storage (MiB) and cold trace-load bytes (decimal MB) / GETs from the same runs.
STORAGE_MB = [
    ("kura", "Kura (Parquet+idx)", 35.6, "35.6 MiB (18.7 Parquet + idx)"),
    ("parquet", "DuckDB Parquet", 21.3, "21.3 MiB (no FTS)"),
    ("vortex", "DuckDB Vortex", 175.2, "175.2 MiB"),
    ("zenith", "Zenith (PAX)", 621.7, "621.7 MiB (17×)"),
]

COLD_READ_MB = [
    ("kura", "Kura", 0.51, "0.51 MB · 2 GETs"),
    ("parquet", "DuckDB Parquet", 1.18, "1.18 MB · 23 GETs"),
    ("vortex", "DuckDB Vortex", 16.97, "17.0 MB · 3 GETs"),
    ("zenith", "Zenith", 651.94, "651.9 MB · full seg"),
]

# Verified 3-run medians on .data/full_1m (1,000,008 spans, 26.72 GB raw, 20 ms S3 RTT), same
# 4-vCPU / 16 GB cloud VM as above. Source: .data/results/scale_1m.json.
SCALE_1M_SERIES = [
    ("kura_ram", "Kura Warm RAM (0 S3)", "#0F766E"),
    ("kura_nvme", "Kura NVMe Restart (0 S3)", "#14B8A6"),
    ("kura_cold", "Kura Cold S3", "#0284C7"),
    ("pq_warm", "DuckDB Parquet Warm", "#475569"),
    ("pq_cold", "DuckDB Parquet Cold", "#94A3B8"),
]

SCALE_1M_MS = [
    (
        "Trace Load (24 spans)",
        {"kura_ram": 39.79, "kura_nvme": 53.45, "kura_cold": 106.11, "pq_warm": 141.74, "pq_cold": 364.01},
    ),
    (
        "Metadata Filter (top-50)",
        {"kura_ram": 1.55, "kura_nvme": 56.34, "kura_cold": 114.64, "pq_warm": 173.30, "pq_cold": 5861.13},
    ),
    (
        "FTS Count by Agent (1M spans)",
        {"kura_ram": 41.96, "kura_nvme": 91.16, "kura_cold": 251.98, "pq_warm": 19478.81, "pq_cold": 20660.31},
    ),
    (
        "Thread Reconstruct (118 spans)",
        {"kura_ram": 69.30, "kura_nvme": 95.12, "kura_cold": 127.05, "pq_warm": 212.31, "pq_cold": 506.73},
    ),
]


def fmt_ms(v: float) -> str:
    if v >= 1000:
        return f"{v:,.0f} ms"
    if v >= 100:
        return f"{v:.0f} ms"
    if v >= 10:
        return f"{v:.1f} ms"
    return f"{v:.2f} ms"


def render_latency_svg() -> str:
    # 780px matches GitHub README column cleanly without shrinking or overflow
    w, h = 780, 480
    left_x = 26
    right_x = 414
    top_y = 112
    group_h = 82
    bar_h = 13
    bar_gap = 3
    chart_w = 276

    min_log = math.log10(0.4)
    max_log = math.log10(4500.0)

    def x_pos(panel_x: float, val: float) -> float:
        t = (math.log10(max(val, 0.4)) - min_log) / (max_log - min_log)
        return panel_x + max(0.0, min(1.0, t)) * chart_w

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="Kura vs DuckDB vs Zenith Cold and Warm Query Latency">',
        "  <style>",
        "    text { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Inter, Roboto, sans-serif; }",
        "    .title { font-size: 16px; font-weight: 700; fill: #0F172A; }",
        "    .sub { font-size: 11.5px; fill: #475569; }",
        "    .panel-title { font-size: 12.5px; font-weight: 700; fill: #0F172A; }",
        "    .group-label { font-size: 11.5px; font-weight: 600; fill: #1E293B; }",
        "    .val { font-size: 10.5px; fill: #334155; font-variant-numeric: tabular-nums; }",
        "    .val-kura { font-size: 10.5px; font-weight: 700; fill: #0F766E; font-variant-numeric: tabular-nums; }",
        "    .tick { font-size: 9.8px; fill: #64748B; }",
        "    .legend { font-size: 11px; fill: #334155; }",
        "  </style>",
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="10" fill="#FFFFFF" stroke="#E2E8F0"/>',
        '  <text x="26" y="32" class="title">Query Latency: Cold S3 vs. Warm Cache</text>',
        '  <text x="26" y="50" class="sub">Lower is better · log scale · 50,016 spans (1.27 GB raw) · 20 ms S3 RTT · 5-run median · 4-vCPU cloud VM · 100% DuckDB parity</text>',
    ]

    lx = 26.0
    for _key, label, color in ENGINES:
        lines.append(f'  <rect x="{lx:.0f}" y="63" width="10" height="10" rx="2.5" fill="{color}"/>')
        lines.append(f'  <text x="{lx + 15:.0f}" y="72" class="legend">{label}</text>')
        lx += len(label) * 7.2 + 30

    lines.append('  <line x1="392" y1="92" x2="392" y2="444" stroke="#E2E8F0"/>')

    panels = [
        ("Cold S3 (fresh process, 20 ms RTT)", left_x, COLD_MS),
        ("Warm Cache (steady state)", right_x, WARM_MS),
    ]
    ticks = [1, 10, 100, 1000]

    for ptitle, px, groups in panels:
        lines.append(f'  <text x="{px}" y="{top_y - 10}" class="panel-title">{ptitle}</text>')
        grid_top = top_y + 4
        grid_bottom = top_y + len(groups) * group_h - 6
        for t in ticks:
            gx = x_pos(px, float(t))
            lines.append(
                f'  <line x1="{gx:.1f}" y1="{grid_top}" x2="{gx:.1f}" y2="{grid_bottom}" stroke="#E2E8F0" stroke-dasharray="3,3"/>'
            )
            lines.append(
                f'  <text x="{gx:.1f}" y="{grid_bottom + 14}" text-anchor="middle" class="tick">{t:,} ms</text>'
            )

        for gi, (glabel, vals) in enumerate(groups):
            gy = top_y + gi * group_h + 13
            lines.append(f'  <text x="{px}" y="{gy}" class="group-label">{glabel}</text>')
            for ei, (ekey, _elabel, color) in enumerate(ENGINES):
                v = vals[ekey]
                by = gy + 6 + ei * (bar_h + bar_gap)
                bx_end = x_pos(px, v)
                bw = max(5.0, bx_end - px)
                lines.append(
                    f'  <rect x="{px}" y="{by}" width="{bw:.1f}" height="{bar_h}" rx="3" fill="{color}"/>'
                )
                cls = "val-kura" if ekey == "kura" else "val"
                lines.append(
                    f'  <text x="{px + bw + 5:.1f}" y="{by + 10}" class="{cls}">{fmt_ms(v)}</text>'
                )

    lines.append(
        '  <text x="26" y="465" class="tick">Kura warm queries: 0 S3 GETs, 0 S3 HEADs. DuckDB Parquet: 11 HEADs (69–112 ms floor). DuckDB Vortex: bypasses external_file_cache.</text>'
    )
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def render_storage_svg() -> str:
    w, h = 780, 306
    left_x = 26
    right_x = 414
    top_y = 96
    row_h = 36
    bar_h = 19

    colors = {k: c for k, _l, c in ENGINES}

    def log_bar(val: float, min_v: float, max_v: float, max_w: float) -> float:
        t = (math.log10(max(val, min_v)) - math.log10(min_v)) / (
            math.log10(max_v) - math.log10(min_v)
        )
        return max(10.0, min(1.0, t) * max_w)

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="S3 Storage Footprint and Cold Read Amplification">',
        "  <style>",
        "    text { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Inter, Roboto, sans-serif; }",
        "    .title { font-size: 16px; font-weight: 700; fill: #0F172A; }",
        "    .sub { font-size: 11.5px; fill: #475569; }",
        "    .panel-title { font-size: 12.5px; font-weight: 700; fill: #0F172A; }",
        "    .lbl { font-size: 11px; fill: #1E293B; }",
        "    .lbl-kura { font-size: 11px; font-weight: 700; fill: #0F766E; }",
        "    .val { font-size: 10.5px; fill: #334155; font-variant-numeric: tabular-nums; }",
        "    .val-kura { font-size: 10.5px; font-weight: 700; fill: #0F766E; font-variant-numeric: tabular-nums; }",
        "    .pill-bg { fill: #F0FDFA; stroke: #99F6E4; }",
        "    .pill-txt { font-size: 10.8px; font-weight: 600; fill: #115E59; }",
        "  </style>",
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="10" fill="#FFFFFF" stroke="#E2E8F0"/>',
        '  <text x="26" y="32" class="title">Storage Footprint &amp; Cold S3 Read Amplification</text>',
        '  <text x="26" y="50" class="sub">Lower is better · log scale · 50,016 agent spans (1.27 GB raw JSON payloads)</text>',
        f'  <text x="{left_x}" y="81" class="panel-title">Total S3 Storage (50k spans)</text>',
        f'  <text x="{right_x}" y="81" class="panel-title">Cold S3 Bytes Read (Trace Load, 9 spans)</text>',
        '  <line x1="392" y1="66" x2="392" y2="238" stroke="#E2E8F0"/>',
    ]

    # Left: bar starts x=142, max_w=138 -> bar ends <=280, label <=380 (<392)
    left_bar_x = 142
    for i, (key, label, mb, text_val) in enumerate(STORAGE_MB):
        y = top_y + i * row_h
        lbl_cls = "lbl-kura" if key == "kura" else "lbl"
        val_cls = "val-kura" if key == "kura" else "val"
        bw = log_bar(mb, 5.0, 900.0, 138.0)
        lines.append(f'  <text x="{left_x}" y="{y + 13.5}" class="{lbl_cls}">{label}</text>')
        lines.append(
            f'  <rect x="{left_bar_x}" y="{y}" width="{bw:.1f}" height="{bar_h}" rx="4" fill="{colors[key]}"/>'
        )
        lines.append(
            f'  <text x="{left_bar_x + bw + 6:.1f}" y="{y + 13.5}" class="{val_cls}">{text_val}</text>'
        )

    # Right: bar starts x=510, max_w=142 -> bar ends <=652, label <=760 (<780)
    right_bar_x = 510
    for i, (key, label, mb, text_val) in enumerate(COLD_READ_MB):
        y = top_y + i * row_h
        lbl_cls = "lbl-kura" if key == "kura" else "lbl"
        val_cls = "val-kura" if key == "kura" else "val"
        bw = log_bar(mb, 0.2, 900.0, 142.0)
        lines.append(f'  <text x="{right_x}" y="{y + 13.5}" class="{lbl_cls}">{label}</text>')
        lines.append(
            f'  <rect x="{right_bar_x}" y="{y}" width="{bw:.1f}" height="{bar_h}" rx="4" fill="{colors[key]}"/>'
        )
        lines.append(
            f'  <text x="{right_bar_x + bw + 6:.1f}" y="{y + 13.5}" class="{val_cls}">{text_val}</text>'
        )

    lines.append('  <rect x="26" y="250" width="728" height="36" rx="8" class="pill-bg"/>')
    lines.append(
        '  <text x="390" y="272" text-anchor="middle" class="pill-txt">200 MB trace stress: Kura 1.61 MB stored · 1.29 MB read (2 GETs) · 268 MB cold-query RSS (vs. DuckDB 705 MB, Zenith 779 MB)</text>'
    )
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def render_scale_1m_svg() -> str:
    w, h = 780, 462
    left_x = 26
    bar_x = 220
    chart_w = 455
    top_y = 104
    group_h = 74
    bar_h = 10
    bar_gap = 2.5

    min_log = math.log10(0.4)
    max_log = math.log10(25000.0)

    def x_pos(val: float) -> float:
        t = (math.log10(max(val, 0.4)) - min_log) / (max_log - min_log)
        return bar_x + max(0.0, min(1.0, t)) * chart_w

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="1 Million Spans Scale Benchmark: Kura vs DuckDB Parquet">',
        "  <style>",
        "    text { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Inter, Roboto, sans-serif; }",
        "    .title { font-size: 16px; font-weight: 700; fill: #0F172A; }",
        "    .sub { font-size: 11.5px; fill: #475569; }",
        "    .group-label { font-size: 11.5px; font-weight: 600; fill: #1E293B; }",
        "    .val { font-size: 10px; fill: #334155; font-variant-numeric: tabular-nums; }",
        "    .val-kura { font-size: 10px; font-weight: 700; fill: #0F766E; font-variant-numeric: tabular-nums; }",
        "    .tick { font-size: 9.8px; fill: #64748B; }",
        "    .legend { font-size: 10.5px; fill: #334155; }",
        "    .pill-bg { fill: #F0FDFA; stroke: #99F6E4; }",
        "    .pill-txt { font-size: 10.2px; font-weight: 600; fill: #115E59; }",
        "  </style>",
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="10" fill="#FFFFFF" stroke="#E2E8F0"/>',
        '  <text x="26" y="31" class="title">At 1,000,000 Spans (26.7 GB raw): Kura vs. Sorted DuckDB Parquet</text>',
        '  <text x="26" y="49" class="sub">Lower is better · log scale · 20 ms S3 RTT · 3-run median · 4-vCPU cloud VM · 100% DuckDB parity · 746 MB total on S3</text>',
    ]

    # Compact legend across 1 clean row
    lx = 26.0
    for _key, label, color in SCALE_1M_SERIES:
        lines.append(f'  <rect x="{lx:.0f}" y="62" width="10" height="10" rx="2.5" fill="{color}"/>')
        lines.append(f'  <text x="{lx + 14:.0f}" y="70.5" class="legend">{label}</text>')
        lx += len(label) * 6.05 + 22

    grid_top = top_y - 12
    grid_bottom = top_y + len(SCALE_1M_MS) * group_h - 8
    for t in [1, 10, 100, 1000, 10000]:
        gx = x_pos(float(t))
        lines.append(
            f'  <line x1="{gx:.1f}" y1="{grid_top}" x2="{gx:.1f}" y2="{grid_bottom}" stroke="#E2E8F0" stroke-dasharray="3,3"/>'
        )
        tlabel = f"{t // 1000}s" if t >= 1000 else f"{t} ms"
        lines.append(
            f'  <text x="{gx:.1f}" y="{grid_bottom + 14}" text-anchor="middle" class="tick">{tlabel}</text>'
        )

    for gi, (glabel, vals) in enumerate(SCALE_1M_MS):
        gy = top_y + gi * group_h
        lines.append(f'  <text x="{left_x}" y="{gy + 32}" class="group-label">{glabel}</text>')
        for si, (skey, _slabel, color) in enumerate(SCALE_1M_SERIES):
            v = vals[skey]
            by = gy + si * (bar_h + bar_gap)
            bw = max(5.0, x_pos(v) - bar_x)
            lines.append(
                f'  <rect x="{bar_x}" y="{by:.1f}" width="{bw:.1f}" height="{bar_h}" rx="2.5" fill="{color}"/>'
            )
            cls = "val-kura" if skey.startswith("kura") else "val"
            lines.append(
                f'  <text x="{bar_x + bw + 5:.1f}" y="{by + 8.5:.1f}" class="{cls}">{fmt_ms(v)}</text>'
            )

    lines.append('  <rect x="26" y="418" width="728" height="30" rx="8" class="pill-bg"/>')
    lines.append(
        '  <text x="390" y="437" text-anchor="middle" class="pill-txt">1M storage: 746 MB on S3 (36× smaller than raw) · Query RSS: 34–117 MB (DuckDB: 1.0–2.2 GB) · 50k concurrent load: 232 QPS (0 errors)</text>'
    )
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


# Verified 5-run medians from Bench v2 (`uv run scripts/bench_complex_search.py --spans 20000 --iterations 5`)
# Local --data-dir mode on a 2-vCPU / 8 GB cloud container, main binary with 8 MiB data pages
# (column-window + offset-index phrase verification): 20,000 realistic 45k-vocab agent spans
# (15.62 MB total) incl. adversarial token-boundary near-misses, 8/8 EXACT DuckDB 2.0.1 parity on counts
# AND newest-20 hit IDs/order.
# Columns: (label, kura_count_ms, duckdb_count_ms, kura_top20_ms, duckdb_top20_ms)
COMPLEX_SEARCH_MS = [
    ("Prefix wildcard (tool:rate_limit*)", 0.44, 5.75, 56.06, 49.52),
    ("Exact error ID (tool:rate_limit_exceeded)", 0.85, 8.06, 60.68, 67.40),
    ("Metadata + range + JSON (duration>30s)", 0.92, 4.38, 58.39, 60.28),
    ("NOT quoted phrase + agent + JSON tier", 1.07, 9.76, 66.98, 72.01),
    ("Scoped refusal phrase (skips 20% sys prompt)", 10.49, 11.16, 91.97, 60.37),
    ("Boolean combo (scoped phrase + JSON + >24h)", 11.71, 13.20, 93.34, 75.67),
    ("Infix wildcard (*watchdog* across all fields)", 12.63, 207.51, 85.55, 258.59),
    ("Boolean OR + NOT (rate_limit* OR *watchdog*)", 12.91, 66.00, 99.98, 115.92),
]


def render_complex_search_svg() -> str:
    w = 780
    left_x = 26
    bar_x = 300
    chart_w = 380
    top_y = 112
    bar_h = 8.5
    bar_gap = 1.8
    group_h = 4 * (bar_h + bar_gap) + 12
    h = int(top_y + len(COMPLEX_SEARCH_MS) * group_h + 70)

    min_log = math.log10(0.2)
    max_log = math.log10(400.0)

    def x_pos(val: float) -> float:
        t = (math.log10(max(val, 0.2)) - min_log) / (max_log - min_log)
        return bar_x + max(0.0, min(1.0, t)) * chart_w

    series = [
        ("Kura count only", "#0F766E", "val-kura"),
        ("DuckDB count(*)", "#475569", "val"),
        ("Kura count + newest 20 hits", "#5EEAD4", "val-kura"),
        ("DuckDB count + newest 20 rows", "#CBD5E1", "val"),
    ]
    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="Bench v2 Complex Text Search: Kura POST /v1/search vs DuckDB 2.0.1">',
        "  <style>",
        "    text { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Inter, Roboto, sans-serif; }",
        "    .title { font-size: 16px; font-weight: 700; fill: #0F172A; }",
        "    .sub { font-size: 11.5px; fill: #475569; }",
        "    .group-label { font-size: 11px; font-weight: 600; fill: #1E293B; }",
        "    .val { font-size: 9px; fill: #334155; font-variant-numeric: tabular-nums; }",
        "    .val-kura { font-size: 9px; font-weight: 700; fill: #0F766E; font-variant-numeric: tabular-nums; }",
        "    .tick { font-size: 9.8px; fill: #64748B; }",
        "    .legend { font-size: 11px; fill: #334155; }",
        "    .pill-bg { fill: #F0FDFA; stroke: #99F6E4; }",
        "    .pill-txt { font-size: 10.2px; font-weight: 600; fill: #115E59; }",
        "  </style>",
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="10" fill="#FFFFFF" stroke="#E2E8F0"/>',
        '  <text x="26" y="31" class="title">Complex Search (Bench v2): Kura POST /v1/search vs. DuckDB 2.0.1</text>',
        '  <text x="26" y="49" class="sub">Lower is better · log scale · 20,000 spans · local --data-dir · 5-run median · 8/8 EXACT parity (counts + top-20 IDs)</text>',
    ]
    for i, (name, color, _cls) in enumerate(series):
        lx = 26 + (i % 2) * 300
        ly = 62 + (i // 2) * 16
        lines.append(f'  <rect x="{lx}" y="{ly}" width="10" height="10" rx="2.5" fill="{color}"/>')
        lines.append(f'  <text x="{lx + 15}" y="{ly + 9}" class="legend">{name}</text>')

    grid_top = top_y - 10
    grid_bottom = top_y + len(COMPLEX_SEARCH_MS) * group_h - 8
    for t in [0.5, 1.0, 2.0, 5.0, 10.0, 25.0, 100.0, 250.0]:
        gx = x_pos(t)
        lines.append(
            f'  <line x1="{gx:.1f}" y1="{grid_top}" x2="{gx:.1f}" y2="{grid_bottom}" stroke="#E2E8F0" stroke-dasharray="3,3"/>'
        )
        tlabel = f"{t:.1f} ms" if t < 1 else f"{int(t)} ms"
        lines.append(
            f'  <text x="{gx:.1f}" y="{grid_bottom + 14}" text-anchor="middle" class="tick">{tlabel}</text>'
        )

    for gi, (glabel, *vals) in enumerate(COMPLEX_SEARCH_MS):
        gy = top_y + gi * group_h
        lines.append(f'  <text x="{left_x}" y="{gy + 18:.1f}" class="group-label">{glabel}</text>')
        for si, (val, (_name, color, cls)) in enumerate(zip(vals, series)):
            by = gy + si * (bar_h + bar_gap)
            bw = max(4.0, x_pos(val) - bar_x)
            lines.append(
                f'  <rect x="{bar_x}" y="{by:.1f}" width="{bw:.1f}" height="{bar_h}" rx="2" fill="{color}"/>'
            )
            lines.append(
                f'  <text x="{bar_x + bw + 4:.1f}" y="{by + 7.5:.1f}" class="{cls}">{fmt_ms(val)}</text>'
            )

    py = h - 44
    lines.append(f'  <rect x="26" y="{py}" width="728" height="30" rx="8" class="pill-bg"/>')
    lines.append(
        f'  <text x="390" y="{py + 19}" text-anchor="middle" class="pill-txt">2-vCPU container · Token/metadata counts: 0.44–1.07 ms (4.8–13.1× faster) · Count + newest 20 hits: 56–100 ms</text>'
    )
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    lat_path = OUT_DIR / "benchmark_latency.svg"
    sto_path = OUT_DIR / "storage_and_read_amp.svg"
    scale_path = OUT_DIR / "scale_1m.svg"
    complex_path = OUT_DIR / "complex_search_bench.svg"
    lat_path.write_text(render_latency_svg(), encoding="utf-8")
    sto_path.write_text(render_storage_svg(), encoding="utf-8")
    scale_path.write_text(render_scale_1m_svg(), encoding="utf-8")
    complex_path.write_text(render_complex_search_svg(), encoding="utf-8")
    print(f"Wrote {lat_path} ({lat_path.stat().st_size} B)")
    print(f"Wrote {sto_path} ({sto_path.stat().st_size} B)")
    print(f"Wrote {scale_path} ({scale_path.stat().st_size} B)")
    print(f"Wrote {complex_path} ({complex_path.stat().st_size} B)")


if __name__ == "__main__":
    main()
