#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ust_bill_rates.py — the one implementation of the DTB3 primary-source refresh (US Treasury via EODHD).

SHARED FILE: the MAS corpus and the data repo (howardus-web/antifragile-data) each carry a byte-identical
copy. price_patch.refresh_dtb3 (runtime, working repo) and the data repo's update.py update_dtb3 (daily
Action, upstream) both call refresh() here, so the two write the same bytes from the same inputs.

Owner decision 2026-12-16 22:35 (DTB3 source simplification)
    The cash rate CDA uses is unchanged: the 3-month Treasury bill secondary-market rate, discount
    basis, percent, as published. What changes is where the number is taken from:
      PRIMARY   US Treasury "Daily Treasury Bill Rates", 13-week bank discount, served by the EODHD
                endpoint /api/ust/bill-rates (rows with tenor "13WK", field "discount").
      REFERENCE FRED DTB3 (H.15) — comparison only, never blocking by its absence, never a fill.
    Evidence reused (read-only, 2026-12-16): 5,491 common observation dates 2005-01-03..2026-12-14 are
    numerically identical; the 225 CDA month-end states are identical; the Treasury series has values on
    days the H.15 release was not published (2025-12-23/24/26).

What this module does and does not do
    * rates/DTB3.csv keeps its schema (observation_date,DTB3; one row per weekday; empty value = no
      observation that day; two-decimal values). Consumers are unchanged.
    * APPEND-ONLY for confirmed values: an existing non-null value is never rewritten. Rows after the
      file's last date are appended from the primary series. A weekday between two primary
      observations with no primary observation is written as an empty (null) row — exactly how the
      series has always represented a day without an observation; the consumer (cda_rule) decides
      whether that null is explained (bond-market holiday) or blocks.
    * No forward fill, no tolerance band, no substitution: a date the primary series does not have is
      never filled from the reference.
    * Two sources disagreeing is recorded, never resolved here: the file's value stays, the
      disagreement goes into the provenance, the wrappers show REVIEW, and cda_rule blocks when a
      disagreement falls on an observation the sensor needs. There is no exception register (Owner
      2026-12-16 23:56): a real conflict stays REVIEW / BLOCK until the sources agree or the data are
      repaired through the explicit recovery path. A disagreement found inside the re-read window is
      carried forward after the window has moved past it, so it cannot disappear silently.
    * The refresh never rebuilds the history (Owner 2026-12-16 23:56): without a valid existing
      CSV / provenance pair it writes nothing (status base_unavailable). Restoring the history is the
      explicit recovery path (restore the last valid pair from the data repo history), not a refresh duty.
    * The provenance says what happened: which rows were inherited from the earlier FRED-acquired file,
      which came from Treasury via EODHD, and what the FRED comparison found. It never carries a key.

Pure functions plus one HTTP helper. Standard library only (the data repo runs it without pandas).
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import math
import re
import urllib.error
import urllib.parse
import urllib.request
from decimal import Decimal, InvalidOperation

UST_BILL_RATES_VERSION = "ust_bill_rates v1.0 (2026-12-17)"

SERIES_ID = "DTB3"
HEADER = "observation_date,DTB3"

# ── primary source (exact strings; the consumer accepts exactly these) ──────────────────────────
ENDPOINT = "https://eodhd.com/api/ust/bill-rates"
PROVIDER = "US_TREASURY"                      # who publishes the number
DISTRIBUTOR = "EODHD"                         # who serves it to us
ACQUISITION_METHOD = "EODHD_UST_BILL_RATES"
TENOR = "13WK"
FIELD = "discount"
REQUEST = {"dataset": "ust/bill-rates", "tenor": TENOR, "field": FIELD, "filter": "filter[year]"}
UNITS = "percent, bank discount basis (as published)"
EODHD_API_KEY_ENV = "EODHD_API_KEY"

# ── reference source (comparison only) ──────────────────────────────────────────────────────────
REFERENCE_PROVIDER = "FRED"
REFERENCE_SERIES = "DTB3 (H.15 Selected Interest Rates)"

OVERLAP_LOOKBACK_DAYS = 45        # the refresh re-reads this much of the existing tail from the primary source
MIN_ROWS = 10000                  # the series starts in 1954; a shorter file is not the series
DETAIL_LIMIT = 200                # at most this many discrepancy records are written; the count is always exact
USER_AGENT = "MAS-data/1.0 (+https://github.com/howardus-web/antifragile-data)"

STATUS_REFRESHED = "refreshed"


class UstAcquisitionError(Exception):
    """Acquisition / validation failure. The message never contains the key or a keyed URL.
    kind: "fetch" (no key / transport) or "invalid" (a response that is not a complete, well-formed answer)."""

    def __init__(self, message, kind: str = "invalid"):
        super().__init__(message)
        self.kind = kind


def redact(text, key: str = "") -> str:
    t = str(text)
    if key:
        t = t.replace(key, "<redacted>")
    return re.sub(r"(api_token=|api_key=)[^&\s'\"]+", r"\1<redacted>", t)


# ── values and the CSV ──────────────────────────────────────────────────────────────────────────
def published_decimal(value, where: str) -> str:
    """A rate as the two-decimal string the series is published with. Notation only — a value with
    non-zero precision beyond two decimals is refused, never rounded."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise UstAcquisitionError(f"non-numeric rate at {where}")
    try:
        d = Decimal(str(value).strip())
    except InvalidOperation:
        raise UstAcquisitionError(f"non-numeric rate at {where}") from None
    if not d.is_finite():
        raise UstAcquisitionError(f"non-finite rate at {where}")
    try:
        q = d.quantize(Decimal("0.01"))
    except InvalidOperation:
        raise UstAcquisitionError(f"rate at {where} is out of range") from None
    if q != d:
        raise UstAcquisitionError(f"rate at {where} has more than two decimals of precision — not representable "
                                  f"in the published notation; refused, not rounded")
    return f"{q:.2f}"


def _same(a: str, b: str) -> bool:
    if a == "" or b == "":
        return a == b
    return Decimal(a) == Decimal(b)


def _iso(s) -> _dt.date:
    if not isinstance(s, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        raise ValueError(f"malformed date {s!r}")
    return _dt.date.fromisoformat(s)


def parse_csv(text: str) -> list:
    """rates/DTB3.csv text -> [(date_str, value_str)]; '' = no observation. Raises ValueError on any
    structural problem (header, date order, non-numeric / non-finite value)."""
    lines = [ln.strip() for ln in str(text).replace("\r", "").split("\n") if ln.strip()]
    if not lines or lines[0] != HEADER:
        raise ValueError(f"header {lines[0] if lines else ''!r} is not {HEADER}")
    rows, prev = [], None
    for n, ln in enumerate(lines[1:], start=2):
        parts = ln.split(",")
        if len(parts) != 2:
            raise ValueError(f"line {n}: expected 2 fields")
        d, v = parts[0].strip(), parts[1].strip()
        _iso(d)
        if prev is not None and d <= prev:
            raise ValueError(f"line {n}: dates not strictly increasing ({prev} -> {d})")
        if v != "":
            try:
                f = float(v)
            except ValueError:
                raise ValueError(f"line {n}: non-numeric value {v!r}") from None
            if not math.isfinite(f):
                raise ValueError(f"line {n}: non-finite value {v!r}")
        rows.append((d, v))
        prev = d
    if not rows:
        raise ValueError("no observations")
    return rows


def render_csv(rows) -> str:
    return HEADER + "\n" + "".join(f"{d},{v}\n" for d, v in rows)


# ── primary acquisition ─────────────────────────────────────────────────────────────────────────
def http_get_json(url: str, timeout: int = 40):
    """GET -> parsed JSON. Errors propagate; callers redact. 4xx other than 429 is not retried."""
    last = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            last = f"HTTP {e.code}"
            if 400 <= e.code < 500 and e.code != 429:
                break
        except Exception as e:  # noqa: BLE001
            last = f"{type(e).__name__}: {e}"
    raise UstAcquisitionError(last or "request failed")


def fetch_primary(years, key: str, http_get=None, today: _dt.date = None):
    """13-week bank discount observations for the given calendar years.
    Returns ({date_str: value_str}, meta). Raises UstAcquisitionError (redacted) on anything that is not a
    complete, well-formed response: each year's payload must be {meta:{total:int}, data:[...]} with
    len(data) == total and no continuation link; every row needs a string date inside the requested year
    and a string tenor; a 13WK row needs a finite two-decimal discount on a weekday, not in the future,
    and a date may appear only once."""
    if not key:
        raise UstAcquisitionError(f"{EODHD_API_KEY_ENV} is not available — primary source not attempted", kind="fetch")
    get = http_get or http_get_json
    today = today or _dt.datetime.now(_dt.timezone.utc).date()
    obs, meta = {}, {}
    for y in years:
        url = ENDPOINT + "?" + urllib.parse.urlencode({"filter[year]": int(y), "api_token": key})
        try:
            payload = get(url)
        except Exception as e:  # noqa: BLE001
            raise UstAcquisitionError(f"request for {y} failed ({redact(e, key)})", kind="fetch") from None
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list) \
                or not isinstance(payload.get("meta"), dict) or isinstance(payload["meta"].get("total"), bool) \
                or not isinstance(payload["meta"].get("total"), int):
            raise UstAcquisitionError(f"response for {y} is not {{meta:{{total}}, data:[...]}}")
        data, total = payload["data"], payload["meta"]["total"]
        if len(data) != total or (payload.get("links") or {}).get("next"):
            raise UstAcquisitionError(f"response for {y} is incomplete ({len(data)} rows, total says {total})")
        n13 = 0
        for row in data:
            if not isinstance(row, dict) or not isinstance(row.get("date"), str) or not isinstance(row.get("tenor"), str):
                raise UstAcquisitionError(f"response for {y} has a row without string date / tenor")
            try:
                d = _iso(row["date"])
            except ValueError:
                raise UstAcquisitionError(f"response for {y} has a malformed date") from None
            if d.year != int(y):
                raise UstAcquisitionError(f"response for {y} contains a row dated {row['date']}")
            if row["tenor"] != TENOR:
                continue
            if FIELD not in row or row[FIELD] is None:
                raise UstAcquisitionError(f"{TENOR} row {row['date']} has no {FIELD}")
            v = published_decimal(row[FIELD], f"{TENOR} {row['date']}")
            if d.weekday() >= 5:
                raise UstAcquisitionError(f"{TENOR} row dated on a weekend ({row['date']})")
            if d > today:
                raise UstAcquisitionError(f"{TENOR} row dated in the future ({row['date']})")
            if row["date"] in obs:
                raise UstAcquisitionError(f"{TENOR} date {row['date']} appears more than once")
            obs[row["date"]] = v
            n13 += 1
        meta[str(int(y))] = {"total_rows": total, "rows_13wk": n13}
    return obs, meta


# ── merge (append-only) and comparisons ─────────────────────────────────────────────────────────
def _weekdays_after(start: _dt.date, end: _dt.date):
    d = start + _dt.timedelta(days=1)
    while d <= end:
        if d.weekday() < 5:
            yield d
        d += _dt.timedelta(days=1)


def merge_primary(rows, obs: dict, window_start: str, primary_rows_from=None):
    """Append-only merge of the primary observations into the existing rows.
    Returns (new_rows, info). Inside the re-read window [window_start, last existing date]:
      existing value == primary value            -> agreed
      existing value != primary value            -> discrepancy; the existing value stays
      existing value, primary has no observation -> discrepancy; the existing value stays
      existing null, primary has a value         -> filled only when the row belongs to the primary era
                                                    (date >= primary_rows_from); otherwise a discrepancy
    After the last existing date: one row per weekday up to the last primary observation, null where the
    primary series has no observation that day."""
    out, agreed, discrepancies, filled = [], 0, [], []
    for d, v in rows:
        if d >= window_start:
            t = obs.get(d)
            if v != "" and t is not None:
                if _same(v, t):
                    agreed += 1
                else:
                    discrepancies.append({"date": d, "file": v, "primary": t})
            elif v != "" and t is None:
                discrepancies.append({"date": d, "file": v, "primary": ""})
            elif v == "" and t is not None:
                if primary_rows_from is not None and d >= primary_rows_from:
                    filled.append({"date": d, "value": t})
                    v = t
                else:
                    discrepancies.append({"date": d, "file": "", "primary": t})
        out.append((d, v))
    last_existing = _iso(rows[-1][0])
    appended = []
    if obs:
        last_primary = _iso(max(obs))
        for day in _weekdays_after(last_existing, last_primary):
            s = day.isoformat()
            appended.append((s, obs.get(s, "")))
    out.extend(appended)
    return out, {"agreed": agreed, "discrepancies": discrepancies, "late_observations_filled": filled,
                 "appended": appended}


def compare_reference(rows, ref_rows) -> dict:
    """File vs the FRED reference, over the whole file. Dates after the reference's last date are
    'pending' (the reference has not published them yet) — not a mismatch."""
    ref = dict(ref_rows)
    ref_last = ref_rows[-1][0]
    file_dates = set()
    mismatches, compared, pending = [], 0, 0
    for d, v in rows:
        file_dates.add(d)
        if d > ref_last:
            pending += 1
            continue
        if d not in ref:
            if v != "":
                mismatches.append({"date": d, "file": v, "reference": "", "note": "reference has no row"})
            continue
        compared += 1
        if not _same(v, ref[d]):
            mismatches.append({"date": d, "file": v, "reference": ref[d]})
    first_file = rows[0][0]
    for d, r in ref_rows:
        if first_file <= d <= rows[-1][0] and d not in file_dates and r != "":
            mismatches.append({"date": d, "file": "", "reference": r, "note": "file has no row"})
    mismatches.sort(key=lambda m: m["date"])
    return {"status": "mismatch" if mismatches else "match", "compared": compared,
            "reference_last_observation": ref_last, "pending_after_reference": pending,
            "mismatch_count": len(mismatches), "mismatches": mismatches[-DETAIL_LIMIT:]}


def unresolved_discrepancies(prov) -> list:
    """[{kind, date|None, detail}] — every recorded source disagreement (there is no exception
    register: every recorded disagreement is unresolved). date None means 'the dates are not all known' (the record was truncated or is
    malformed): the consumer must treat it as touching every date. A provenance without the two check
    blocks (the earlier FRED-only provenance, a fixture) has nothing to report."""
    out = []
    if not isinstance(prov, dict):
        return out
    for kind, block_key, list_key, count_key in (("primary", "primary_check", "discrepancies", "discrepancy_count"),
                                                 ("reference", "reference_check", "mismatches", "mismatch_count")):
        block = prov.get(block_key)
        if block is None:
            continue
        if not isinstance(block, dict):
            out.append({"kind": kind, "date": None, "detail": f"{block_key} is malformed"})
            continue
        if kind == "reference" and block.get("status") == "unavailable":
            continue
        items, count = block.get(list_key), block.get(count_key)
        if not isinstance(items, list) or isinstance(count, bool) or not isinstance(count, int) or count < len(items):
            out.append({"kind": kind, "date": None, "detail": f"{block_key} is malformed"})
            continue
        for rec in items:
            if not isinstance(rec, dict) or not isinstance(rec.get("date"), str):
                out.append({"kind": kind, "date": None, "detail": f"{block_key} has a malformed record"})
            else:
                other = rec.get("primary") if kind == "primary" else rec.get("reference")
                out.append({"kind": kind, "date": rec["date"],
                            "detail": f"file {rec.get('file')!r} vs {'Treasury' if kind == 'primary' else 'FRED'} {other!r}"})
        if count > len(items):
            out.append({"kind": kind, "date": None, "detail": f"{count - len(items)} further records not listed"})
    return out


# ── the refresh ─────────────────────────────────────────────────────────────────────────────────
def _inherited_summary(prev_prov) -> dict:
    keep = ("provider", "source", "acquisition_method", "fetched_at_utc", "sha256", "last_observation", "writer")
    return {k: prev_prov[k] for k in keep if isinstance(prev_prov, dict) and k in prev_prov}


def refresh(existing_text, existing_prov, key: str, now_utc: _dt.datetime, writer: str,
            http_get=None, reference_text=None, reference_error=None, reference_info=None) -> dict:
    """One refresh of rates/DTB3.csv. No file I/O: returns {"status", "reason"?, "body"?, "provenance"?, ...};
    the caller replaces the CSV / provenance pair only when status == "refreshed".

    existing_text      the current CSV text, or None when the current pair is absent / not valid input (-> base_unavailable)
    existing_prov      the current provenance dict (or None)
    key                EODHD key ("" -> no_credential; nothing is written)
    reference_text     FRED DTB3 in the same CSV notation, or None with reference_error saying why
    reference_info     non-secret description of how the reference was fetched ({"source", "acquisition_method"})

    status: refreshed | no_credential | fetch_failed | invalid_response | stale_response | base_unavailable
    (base_unavailable = no valid existing pair; nothing is rebuilt or written)
    """
    rec = {"series": SERIES_ID, "provider": PROVIDER, "distributor": DISTRIBUTOR, "source": ENDPOINT,
           "acquisition_method": ACQUISITION_METHOD}
    ref_rows, ref_problem = None, reference_error
    if reference_text is not None:
        try:
            ref_rows = parse_csv(reference_text)
            if len(ref_rows) < MIN_ROWS:
                ref_rows, ref_problem = None, f"reference response has only {len(ref_rows)} rows (truncated)"
        except ValueError as e:
            ref_rows, ref_problem = None, f"reference response is not valid ({e})"
    elif not ref_problem:
        ref_problem = "reference not fetched"

    rows = None
    if existing_text is not None:
        try:
            rows = parse_csv(existing_text)
            rec["previous_last_observation"] = rows[-1][0]
        except ValueError as e:
            rec["previous_file_error"] = str(e)[:200]
    if rows is None:
        # No valid existing history: the refresh writes nothing and rebuilds nothing (Owner 2026-12-16 23:56).
        # The history is restored through the explicit recovery path, not by a routine refresh.
        return {**rec, "status": "base_unavailable",
                "reason": "no valid existing CSV / provenance pair — a routine refresh does not rebuild the history; "
                          "restore the last valid pair through the explicit recovery path (data repo history)"}
    if not key:
        return {**rec, "status": "no_credential",
                "reason": f"{EODHD_API_KEY_ENV} is not available — primary source not attempted; existing file left as it is"}

    last_existing = _iso(rows[-1][0])
    window_start_d = last_existing - _dt.timedelta(days=OVERLAP_LOOKBACK_DAYS)
    window_start = window_start_d.isoformat()
    years = list(range(window_start_d.year, max(now_utc.date().year, last_existing.year) + 1))
    try:
        obs, fetch_meta = fetch_primary(years, key, http_get=http_get, today=now_utc.date())
    except UstAcquisitionError as e:
        return {**rec, "status": "fetch_failed" if e.kind == "fetch" else "invalid_response", "reason": redact(e, key)[:240]}
    in_window = {d: v for d, v in obs.items() if d >= window_start}
    if not in_window:
        return {**rec, "status": "invalid_response", "reason": f"primary response has no {TENOR} observation since {window_start}"}
    nonnull_existing = [d for d, v in rows if v != ""]
    if nonnull_existing and max(in_window) < nonnull_existing[-1]:
        return {**rec, "status": "stale_response",
                "reason": f"primary response ends {max(in_window)}, existing file has an observation on {nonnull_existing[-1]}"}

    prev_is_primary = (isinstance(existing_prov, dict) and existing_prov.get("provider") == PROVIDER
                       and isinstance(existing_prov.get("composition"), dict))
    if prev_is_primary:
        comp = dict(existing_prov["composition"])
    else:
        comp = {"inherited_through": rows[-1][0], "inherited_from": _inherited_summary(existing_prov),
                "primary_rows_from": None}
    new_rows, info = merge_primary(rows, in_window, window_start, primary_rows_from=comp.get("primary_rows_from"))
    # A disagreement recorded by an earlier refresh on a date the window no longer re-reads is carried
    # forward unchanged (it is not re-checked, so it cannot be cleared here); one that the window still
    # covers is re-checked above. A truncated earlier record carries its unlisted remainder as a count.
    carried, carried_unlisted = [], 0
    if prev_is_primary and isinstance(existing_prov.get("primary_check"), dict):
        pc = existing_prov["primary_check"]
        prev_list = pc.get("discrepancies") if isinstance(pc.get("discrepancies"), list) else []
        prev_count = pc.get("discrepancy_count")
        carried = [r for r in prev_list if isinstance(r, dict) and isinstance(r.get("date"), str) and r["date"] < window_start]
        if isinstance(prev_count, int) and not isinstance(prev_count, bool) and prev_count > len(prev_list):
            carried_unlisted = prev_count - len(prev_list)
        elif not isinstance(prev_count, int) or isinstance(prev_count, bool) or not isinstance(pc.get("discrepancies"), list):
            carried_unlisted = 1          # unreadable earlier record: treated as unknown dates
    disc_all = sorted(carried + info["discrepancies"], key=lambda r: r["date"])
    if info["agreed"] == 0:
        return {**rec, "status": "invalid_response",
                "reason": f"no observation since {window_start} agrees between the existing file and the primary response "
                          f"({len(info['discrepancies'])} disagree) — the response cannot be anchored to the series"}
    if len(new_rows) < MIN_ROWS:
        return {**rec, "status": "invalid_response", "reason": f"only {len(new_rows)} rows"}
    if info["appended"] and comp.get("primary_rows_from") is None:
        comp["primary_rows_from"] = info["appended"][0][0]
    comp["primary_rows"] = (sum(1 for d, _ in new_rows if d >= comp["primary_rows_from"])
                            if comp.get("primary_rows_from") else 0)

    if ref_rows is not None:
        reference_check = {"provider": REFERENCE_PROVIDER, "series": REFERENCE_SERIES, **(reference_info or {}),
                           **compare_reference(new_rows, ref_rows)}
    else:
        reference_check = {"provider": REFERENCE_PROVIDER, "series": REFERENCE_SERIES, **(reference_info or {}),
                           "status": "unavailable", "reason": str(ref_problem)[:200],
                           "mismatch_count": 0, "mismatches": []}
    body = render_csv(new_rows)
    nonnull = [d for d, v in new_rows if v != ""]
    disc = disc_all
    prov = {
        **rec,
        "live_acquisition": True,
        "request": {**REQUEST, "years": years},
        "request_semantics": "13-week bank discount exactly as served (two decimals, percent); client-side tenor "
                             "selection; credential not recorded",
        "primary_response": fetch_meta,
        "units": UNITS,
        "economic_series": "3-month Treasury bill secondary market rate, discount basis — the same published number as "
                           "FRED DTB3 (H.15); the source of acquisition changed, the series did not",
        "fetched_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sha256": hashlib.sha256(body.encode("utf-8")).hexdigest(),
        "rows": len(new_rows), "first_observation": new_rows[0][0], "last_observation": new_rows[-1][0],
        "last_non_null_observation": nonnull[-1] if nonnull else None,
        "null_rows": len(new_rows) - len(nonnull),
        "composition": comp,
        "appended_rows": len(info["appended"]),
        "appended_first": info["appended"][0][0] if info["appended"] else None,
        "late_observations_filled": info["late_observations_filled"][-DETAIL_LIMIT:],
        "primary_check": {"window_start": window_start, "agreed": info["agreed"],
                          "discrepancy_count": len(disc) + carried_unlisted, "discrepancies": disc[-DETAIL_LIMIT:],
                          "carried_forward": len(carried) + carried_unlisted,
                          "rule": "an existing value is never rewritten; a disagreement is recorded, carried forward once the "
                                  "window has moved past it, and left for the Owner"},
        "reference_check": reference_check,
        "writer": writer,
        "module": UST_BILL_RATES_VERSION,
    }
    unresolved = unresolved_discrepancies(prov)
    summary = {"status": STATUS_REFRESHED, "rows": prov["rows"], "first_observation": prov["first_observation"],
               "last_observation": prov["last_observation"], "last_non_null_observation": prov["last_non_null_observation"],
               "sha256": prov["sha256"], "fetched_at_utc": prov["fetched_at_utc"],
               "appended_rows": prov["appended_rows"], "late_filled": len(info["late_observations_filled"]),
               "primary_discrepancy_count": len(disc) + carried_unlisted,
               "reference_status": reference_check["status"],
               "reference_reason": reference_check.get("reason"),
               "reference_last_observation": reference_check.get("reference_last_observation"),
               "reference_mismatch_count": reference_check["mismatch_count"],
               "unresolved_discrepancies": len(unresolved),
               "unresolved_dates": sorted({u["date"] or "unknown" for u in unresolved})[-10:]}
    return {**rec, **summary, "body": body, "provenance": prov}


# ── wrapper gate (monitor_pipeline / observation_runner share this one mapping) ─────────────────
def gate_from_log_entry(entry) -> tuple:
    """price_patch's dtb3_refresh log entry -> (level, message) for the named dtb3_refresh gate.
    PASS   refreshed and no source disagreement (FRED unavailable / not yet published is said, not penalised)
    REVIEW no record, any status other than refreshed, or any disagreement between the sources (there is no
           exception register, so every recorded disagreement is unresolved)
    Display only: whether the data are sufficient for a signal date is decided by cda_rule (fail closed)."""
    if not isinstance(entry, dict):
        return "REVIEW", "price_patch 本次沒有產出 dtb3_refresh 紀錄——DTB3 刷新結果未知（未驗證不等於成功）"
    status = entry.get("status")
    if status != STATUS_REFRESHED:
        return "REVIEW", (f"DTB3（財政部 13 週 bank discount，經 EODHD）刷新未成功：{status}"
                          + (f"（{entry.get('reason')}）" if entry.get("reason") else "")
                          + f"；工作 repo 既有檔未被覆寫，最後觀測 {entry.get('previous_last_observation') or '不明'}"
                          "；是否足夠由 CDA 月末感測 fail-closed 判定")
    ref = entry.get("reference_status")
    if ref == "match":
        ref_txt = f"FRED 對照一致（FRED 發布到 {entry.get('reference_last_observation')}）"
    elif ref == "unavailable":
        ref_txt = f"FRED 對照本次無法取得（{entry.get('reference_reason') or '原因不明'}；不影響刷新）"
    elif ref == "mismatch":
        ref_txt = f"FRED 對照有 {entry.get('reference_mismatch_count')} 筆不一致"
    else:
        ref_txt = "FRED 對照結果不明"
    head = (f"DTB3（財政部 13 週 bank discount，經 EODHD）刷新成功，最後觀測 {entry.get('last_observation')}"
            + (f"，本次附加 {entry.get('appended_rows')} 列" if entry.get("appended_rows") else "")
            + (f"，補上 {entry.get('late_filled')} 筆晚到的觀測" if entry.get("late_filled") else "")
            + f"；{ref_txt}")
    unresolved = entry.get("unresolved_discrepancies")
    if isinstance(unresolved, bool) or not isinstance(unresolved, int) or ref not in ("match", "unavailable", "mismatch"):
        return "REVIEW", head + "；來源比對結果無法判讀"
    if unresolved == 0 and (ref == "mismatch" or entry.get("primary_discrepancy_count")):
        return "REVIEW", head + "；紀錄記有不一致卻沒有列為未釐清——來源比對結果無法判讀"
    if unresolved > 0:
        return "REVIEW", (head + f"；兩個來源有 {unresolved} 筆未釐清的不一致（日期：{', '.join(entry.get('unresolved_dates') or [])}）"
                          f"——檔案的值沒有被改寫、沒有擇一採用；落在 CDA 感測所需觀測上時月末 BLOCK，由 Owner 決定")
    return "PASS", head
