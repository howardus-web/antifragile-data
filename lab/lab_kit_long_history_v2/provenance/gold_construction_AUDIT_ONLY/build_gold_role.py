#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""build_gold_role.py — AUDIT ONLY. How data/gold/gold_role_monthly_returns.csv of lab_kit_long_history_v2 was built.

RESEARCH_ONLY · LAB_LONG_HISTORY · PROXY_CONTAINING · NOT_PRODUCTION_EQUIVALENT

Never imported or executed by the Research Harness. The Harness consumes the frozen returns file as-is.
Inputs are the three raw files carried in the kit (data/gold/); nothing is downloaded here.

Rule (Owner decision 2026-12-09: the gold role is real gold, not CEF):
  month <= 2000-08          ret = WB_avg[m] / WB_avg[m-1] - 1        source "proxy WB_AVG"
                            World Bank Pink Sheet monthly AVERAGE gold price (not a month-end price) — approximation
  2000-09 .. 2004-11        ret = GC[m] / GC[m-1] - 1                source "proxy GC_F"
                            COMEX gold front-month futures, last daily close of the month (first base = 2000-08-31)
  month >= 2004-12          ret = GLD[m] / GLD[m-1] - 1              source "real GLD"
                            GLD adjusted close, last daily observation of the month (first base = 2004-11-30;
                            2004-12 is the first full month of real GLD)
No fee adjustment, no fitted parameter, no interpolation, no fill. Only complete months are written.

usage: python3 build_gold_role.py <kit_dir> <out_csv>
"""
import csv, sys
from pathlib import Path

WB_LAST, GC_FIRST, GLD_FIRST = "2000-08", "2000-09", "2004-12"

def month_end_last(path):                      # lab-kit price file: 3 header rows, then Date,Value
    out = {}
    with open(path, newline="") as f:
        for i, row in enumerate(csv.reader(f)):
            if i < 3 or len(row) < 2 or not row[1]: continue
            out[row[0][:7]] = (row[0], float(row[1]))
    return out

def main(kit, dst):
    kit = Path(kit)
    wb = {}
    with open(kit / "data/gold/worldbank_gold_monthly_avg.csv", newline="") as f:
        rd = csv.reader(f); next(rd)
        for m, p in rd: wb[m] = float(p)
    gc = month_end_last(kit / "data/gold/GC_F_daily_close.csv")
    gld = month_end_last(kit / "data/gold/GLD.csv")
    last_raw_month = max(gld)                                   # may be partial -> excluded
    rows = []
    ms = sorted(wb)
    for a, b in zip(ms, ms[1:]):
        if b <= WB_LAST: rows.append((b, wb[b] / wb[a] - 1.0, "proxy WB_AVG"))
    ms = sorted(gc)
    for a, b in zip(ms, ms[1:]):
        if GC_FIRST <= b < GLD_FIRST: rows.append((b, gc[b][1] / gc[a][1] - 1.0, "proxy GC_F"))
    ms = sorted(gld)
    for a, b in zip(ms, ms[1:]):
        if b >= GLD_FIRST and b < last_raw_month: rows.append((b, gld[b][1] / gld[a][1] - 1.0, "real GLD"))
    rows.sort()
    months = [r[0] for r in rows]
    assert len(set(months)) == len(months)
    y, m = map(int, months[0].split("-"))
    for k, mm in enumerate(months):                            # contiguity: no missing calendar month
        yy, mo = divmod((y * 12 + m - 1) + k, 12)
        assert mm == f"{yy:04d}-{mo + 1:02d}", (mm, k)
    with open(dst, "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n"); w.writerow(["", "ret", "source"])
        for mm, r, s in rows: w.writerow([mm, f"{r:.10g}", s])
    print(len(rows), months[0], months[-1])

if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
