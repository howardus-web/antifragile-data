#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""verify_kit.py — standalone integrity check for lab_kit_long_history_v2 (stdlib only).

RESEARCH_ONLY · LAB_LONG_HISTORY · PROXY_CONTAINING · NOT_PRODUCTION_EQUIVALENT

Checks, without importing anything from the MAS corpus:
  1. every file listed in KIT_MANIFEST.json exists and has the recorded SHA-256;
  2. the payload identity (hash over the data/ file list) equals the manifest's own value
     and, if --expect is given, the identity registered in long_history_universe.REGISTERED_KITS;
  3. the 2011-10 true-BTAL splice (same check as kit v1);
  4. the gold role: months before 2004-12 carry a proxy label ("proxy WB_AVG" up to 2000-08, "proxy GC_F"
     2000-09..2004-11), months from 2004-12 are labelled "real GLD" and equal the month-end returns of the raw
     GLD file in the kit; the series is contiguous and holds complete months only; the proxy months are
     recomputed from the two raw proxy files carried in the kit;
  5. every non-gold data file is byte-identical to kit v1 when --v1 <dir> is given;
  6. prints the common monthly support that the frozen series imply (derived, not hard-coded).

It validates frozen bytes. It does NOT fit F1, rebuild S3, download or repair anything.
The loader / constructor used by the Research Harness is long_history_universe.py in the MAS corpus.

usage:  python3 verify_kit.py [--kit <dir>] [--expect <payload_identity_sha256>] [--v1 <kit v1 dir>]
"""
import argparse, csv, hashlib, json, sys
from pathlib import Path

def sha(p): return hashlib.sha256(Path(p).read_bytes()).hexdigest()

def month_of(s): return s[:7]

def last_month_series(path):          # daily Date,Value (3 header rows) -> {YYYY-MM: last value}
    out = {}
    with open(path, newline='') as f:
        for i, row in enumerate(csv.reader(f)):
            if i < 3 or len(row) < 2 or not row[1]: continue
            out[month_of(row[0])] = float(row[1])
    return out

def next_month(m):
    y, mo = int(m[:4]), int(m[5:7]); return f'{y + (mo == 12):04d}-{mo % 12 + 1:02d}'

def main():
    ap = argparse.ArgumentParser(); ap.add_argument('--kit', default=str(Path(__file__).resolve().parent)); ap.add_argument('--expect'); ap.add_argument('--v1')
    a = ap.parse_args(); kit = Path(a.kit); man = json.loads((kit / 'KIT_MANIFEST.json').read_text(encoding='utf-8'))
    bad = []
    for rel, meta in man['files'].items():
        p = kit / rel
        if not p.is_file(): bad.append(f'MISSING {rel}')
        elif sha(p) != meta['sha256']: bad.append(f'HASH MISMATCH {rel}')
    payload = sorted((k, v['sha256']) for k, v in man['files'].items() if v.get('class') == 'data')
    identity = hashlib.sha256('\n'.join(f'{k}  {h}' for k, h in payload).encode()).hexdigest()
    if identity != man['payload_identity_sha256']: bad.append('payload identity differs from manifest')
    if a.expect and identity != a.expect: bad.append('payload identity differs from --expect')
    roles = man['roles']; true_btal = {}
    with open(kit / roles['BTAL']['true_btal_overlap_file'], newline='') as f:
        rd = csv.reader(f); head = next(rd); j = head.index(roles['BTAL']['true_btal_overlap_column'])
        for row in rd:
            if row and row[j] != '': true_btal[row[0]] = float(row[j])
    splice = roles['BTAL']['splice_month']; btal = {}
    for v in man['btal_variants']:
        ret = {}; worst = 0.0; n = 0
        with open(kit / roles['BTAL']['variants'][v]['file'], newline='') as f:
            rd = csv.reader(f); next(rd)
            for m, r, src in rd:
                ret[m] = float(r)
                if m < splice and src != f'proxy {v}': bad.append(f'{v}: {m} before splice not labelled proxy')
                if m >= splice:
                    if src != 'real BTAL': bad.append(f'{v}: {m} from splice not labelled real BTAL')
                    if m in true_btal: worst = max(worst, abs(ret[m] - true_btal[m])); n += 1
        if worst > 1e-12: bad.append(f'{v}: differs from true BTAL after splice by {worst}')
        btal[v] = ret
        print(f'splice {v}: first real-BTAL month {min(m for m in ret if m >= splice)}; {n} true-BTAL months checked; max |diff| {worst:.1e}')
    # ── gold role
    g = roles['GLD']; gs = g['splice_month']; gold = {}; gsrc = {}
    with open(kit / g['file'], newline='') as f:
        rd = csv.reader(f); next(rd)
        for m, r, src in rd: gold[m] = float(r); gsrc[m] = src
    months = sorted(gold)
    if any(next_month(x) != y for x, y in zip(months, months[1:])): bad.append('gold: missing calendar month')
    raw = {k: last_month_series(kit / v['file']) for k, v in g['raw_inputs'].items() if v['kind'] != 'monthly_average'}
    wb = {}
    with open(kit / g['raw_inputs']['WB_AVG']['file'], newline='') as f:
        rd = csv.reader(f); next(rd)
        for m, p in rd: wb[m] = float(p)
    gld = raw['GLD']; gc = raw['GC_F']; worst = {'real GLD': 0.0, 'proxy GC_F': 0.0, 'proxy WB_AVG': 0.0}; cnt = dict.fromkeys(worst, 0)
    def prev(m):
        y, mo = int(m[:4]), int(m[5:7]); return f'{y - (mo == 1):04d}-{(mo - 2) % 12 + 1:02d}'
    for m in months:
        s = gsrc[m]
        if m >= gs and s != 'real GLD': bad.append(f'gold: {m} from splice not labelled real GLD')
        if m < gs and s not in ('proxy WB_AVG', 'proxy GC_F'): bad.append(f'gold: {m} before splice not labelled proxy')
        src = {'real GLD': gld, 'proxy GC_F': gc, 'proxy WB_AVG': wb}.get(s)
        if src is None or m not in src or prev(m) not in src: bad.append(f'gold: {m} ({s}) cannot be recomputed from the raw file'); continue
        worst[s] = max(worst[s], abs(gold[m] - (src[m] / src[prev(m)] - 1.0))); cnt[s] += 1
    for s, w in worst.items():
        if w > 1e-9: bad.append(f'gold: {s} differs from its raw file by {w}')
        seg = [m for m in months if gsrc[m] == s]
        print(f'gold {s}: {seg[0]} .. {seg[-1]} ({cnt[s]} months recomputed from the raw file; max |diff| {w:.1e})')
    if months[-1] >= max(gld): bad.append('gold: last month is the (possibly partial) last raw GLD month')
    if min(m for m in months if gsrc[m] == 'real GLD') != gs: bad.append('gold: first real-GLD month is not the splice month')
    # ── v1 comparison (only the gold role may differ)
    if a.v1:
        v1 = Path(a.v1); m1 = json.loads((v1 / 'KIT_MANIFEST.json').read_text(encoding='utf-8'))
        same = [k for k, v in man['files'].items() if v.get('class') == 'data' and not k.startswith('data/gold/')]
        for k in same:
            if m1['files'].get(k, {}).get('sha256') != man['files'][k]['sha256'] or sha(v1 / k) != sha(kit / k): bad.append(f'v1 differs: {k}')
        print(f'vs kit v1: {len(same)} non-gold data files byte-identical; v1 gold = {m1["roles"]["GLD"]["source_series"]}')
    px = {r: last_month_series(kit / roles[r]['file']) for r in ('QQQ', 'TLT', 'XLE')}
    mf = {}
    with open(kit / roles['MF']['file'], newline='') as f:
        rd = csv.reader(f); next(rd)
        for row in rd:
            if len(row) >= 2 and row[0] and row[1]: mf[month_of(row[0])] = float(row[1])
    for v in man['btal_variants']:
        ms = set(mf) & set(btal[v]) & set(gold)
        for r in px: ms &= set(sorted(px[r])[1:])            # first month of a price series has no return
        ms = sorted(ms); print(f'common monthly support {v}: {ms[0]} .. {ms[-1]} ({len(ms)} return months; first full 12M signal month = month 12, holding from month 13)')
    print('payload identity:', identity); print('labels:', ', '.join(man['labels']))
    if bad:
        print('FAIL'); [print('  ', b) for b in bad]; sys.exit(1)
    print(f"ALL CHECKS PASS — {len(man['files'])} files")

if __name__ == '__main__':
    main()
