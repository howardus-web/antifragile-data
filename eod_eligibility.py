"""eod_eligibility.py — 收盤資料資格判斷（EOD eligibility），data repo 與 MAS corpus 共用同一份檔案。

問題（2026-12-12 調查）：yfinance 的日線會把「今天還在交易中的那根」當成一列回傳。
GitHub Action 的排程一旦延遲到某個市場的盤中（例如台灣時間 18:55＝倫敦 10:55），
update.py 就會把盤中價當成當天收盤寫進 repo；price_patch 在盤中執行時也會用同樣的
盤中值補空列。下游（報告、月末估值、Observation、Harness）無法分辨。

本模組只回答一個問題：某個 Yahoo 代號在某個日期的那一根日線，現在是不是已經定案的收盤。
  - 交易所掛牌的標的：該日是交易所 session，且 session 的實際收盤時間（含半日市）
    加上 CLOSE_BUFFER_MINUTES 已經過去。
  - 外匯（代號以 =X 結尾）：Yahoo 的 FX 日線以倫敦日期為界（index 為 Europe/London 午夜）；
    倫敦當天結束後（再加緩衝）那一根才算定案。
  - 已定案日期之前的列一律不受影響（包括非 session 的日期——本模組不改寫任何歷史，
    只擋「尾端還沒定案」的列）。

行事曆來源：pinned exchange_calendars==4.13.2（與 MAS vehicle_registry 報價 gate 同一個套件與版本）。
套件不存在或版本不符 → EodEligibilityError（fail closed：無法確認就不寫，不假設）。
寫入端（update.py、price_patch.py）都只透過 last_final_date()／is_final()／filter_final_dates()
判斷，不在各自檔案裡另寫一套規則。

純函式、無網路、無檔案 I/O。
"""
from __future__ import annotations

import datetime as _dt
from typing import Dict, Iterable, List, Optional, Tuple

EOD_ELIGIBILITY_VERSION = "eod_eligibility v1.1 (2026-12-24 CANDIDATE: + recent_final_sessions)"
CALENDAR_PACKAGE = "exchange_calendars"
CALENDAR_PINNED_VERSION = "4.13.2"
# 收盤後的緩衝：交易所收盤（含收盤競價）後，資料供應商的日線通常要幾分鐘到幾十分鐘才定案。
# 這是營運參數，不是 alpha 參數；報告在收盤數小時後才跑，緩衝長一點沒有代價。
CLOSE_BUFFER_MINUTES = 60
FX_VENUE = "FX_LONDON_DAY"
FX_DAY_TZ = "Europe/London"

# Yahoo 代號後綴 → exchange_calendars 的交易所代碼。沒有後綴＝美股（XNYS）。
SUFFIX_VENUE: Dict[str, str] = {
    ".TWO": "XTAI",
    ".TW": "XTAI",
    ".L": "XLON",
    ".SW": "XSWX",
    ".PA": "XPAR",
    ".TO": "XTSE",
}

_CAL_CACHE: Dict[Tuple[str, int], object] = {}


class EodEligibilityError(RuntimeError):
    """無法可靠判斷（行事曆不可用、代號無法對應交易所、now 沒有時區）。呼叫端必須 fail closed。"""


def calendar_status() -> Dict[str, Optional[str]]:
    try:
        import importlib.metadata as _md
        ver = _md.version(CALENDAR_PACKAGE)
    except Exception:  # noqa: BLE001
        return {"status": "NOT_INSTALLED", "installed": None, "pinned": CALENDAR_PINNED_VERSION}
    return {"status": "OK" if ver == CALENDAR_PINNED_VERSION else "VERSION_MISMATCH",
            "installed": ver, "pinned": CALENDAR_PINNED_VERSION}


def venue_of(yahoo_ticker: str) -> str:
    t = str(yahoo_ticker).strip()
    if not t:
        raise EodEligibilityError("empty ticker")
    if t.endswith("=X"):
        return FX_VENUE
    if t.startswith("^") or t.endswith("=F"):
        raise EodEligibilityError(f"{t}: index/futures symbols are not covered by eod_eligibility v1.0")
    if "." in t:
        suf = "." + t.rsplit(".", 1)[-1]
        if suf in SUFFIX_VENUE:
            return SUFFIX_VENUE[suf]
        raise EodEligibilityError(f"{t}: unrecognised exchange suffix {suf}")   # 未知後綴即拒絕，不猜
    return "XNYS"                                                              # 美股（BRK-B 這類用 '-'）


def _require_aware(now) -> _dt.datetime:
    if not isinstance(now, _dt.datetime) or now.tzinfo is None:
        raise EodEligibilityError("now must be a timezone-aware datetime")
    return now.astimezone(_dt.timezone.utc)


def _calendar(venue: str, year: int):
    st = calendar_status()
    if st["status"] != "OK":
        raise EodEligibilityError(f"{CALENDAR_PACKAGE} {st['status']} (installed {st['installed']}, pinned "
                                  f"{st['pinned']}) — install with pip install {CALENDAR_PACKAGE}=="
                                  f"{CALENDAR_PINNED_VERSION}; cannot decide EOD eligibility (fail closed)")
    key = (venue, year)
    if key not in _CAL_CACHE:
        try:
            import exchange_calendars as _xc
            _CAL_CACHE[key] = _xc.get_calendar(venue, start=f"{year - 1}-01-01", end=f"{year + 1}-12-31")
        except Exception as e:  # noqa: BLE001
            raise EodEligibilityError(f"{venue}: calendar unavailable for {year}: {e}") from e
    return _CAL_CACHE[key]


def last_final_date(yahoo_ticker: str, now, buffer_minutes: int = CLOSE_BUFFER_MINUTES) -> str:
    """最後一個「日線已定案」的日期（ISO）。這個日期之後的列都還沒定案，不得寫入。"""
    now_utc = _require_aware(now)
    cut = now_utc - _dt.timedelta(minutes=int(buffer_minutes))
    venue = venue_of(yahoo_ticker)
    if venue == FX_VENUE:
        from zoneinfo import ZoneInfo
        return (cut.astimezone(ZoneInfo(FX_DAY_TZ)).date() - _dt.timedelta(days=1)).isoformat()
    d = cut.date() + _dt.timedelta(days=1)          # 從（UTC）明天往回找，涵蓋時區差
    for _ in range(30):
        cal = _calendar(venue, d.year)
        s = d.isoformat()
        try:
            is_sess = bool(cal.is_session(s))
        except Exception as e:  # noqa: BLE001
            raise EodEligibilityError(f"{venue} {s}: calendar lookup failed: {e}") from e
        if is_sess:
            close = cal.session_close(s).to_pydatetime()
            if close.tzinfo is None:
                close = close.replace(tzinfo=_dt.timezone.utc)
            if close <= cut:
                return s
        d -= _dt.timedelta(days=1)
    raise EodEligibilityError(f"{yahoo_ticker}: no closed {venue} session within 30 days before {cut.isoformat()}")


def recent_final_sessions(yahoo_ticker: str, now, n: int, buffer_minutes: int = CLOSE_BUFFER_MINUTES) -> List[str]:
    """最近 n 個已定案的正式交易日（ISO，升冪），只看該代號所屬交易所的行事曆，與任何價格檔無關（v1.1，2026-12-24）。
    「哪幾天應該有價」不得由價格檔自己投票：整批檔案同一天一起缺時，投票會把那天當成休市（2026-12-22 的事故）。"""
    venue = venue_of(yahoo_ticker)
    if venue == FX_VENUE:
        raise EodEligibilityError(f"{yahoo_ticker}: FX has no exchange session calendar")
    d = _dt.date.fromisoformat(last_final_date(yahoo_ticker, now, buffer_minutes))
    out: List[str] = []
    for _ in range(int(n) * 3 + 30):
        if len(out) >= int(n):
            break
        s = d.isoformat()
        try:
            if _calendar(venue, d.year).is_session(s):
                out.append(s)
        except EodEligibilityError:
            raise
        except Exception as e:  # noqa: BLE001
            raise EodEligibilityError(f"{venue} {s}: calendar lookup failed: {e}") from e
        d -= _dt.timedelta(days=1)
    return sorted(out)


def is_final(yahoo_ticker: str, date_str: str, now, buffer_minutes: int = CLOSE_BUFFER_MINUTES) -> bool:
    return str(date_str)[:10] <= last_final_date(yahoo_ticker, now, buffer_minutes)


def filter_final_dates(dates: Iterable, yahoo_ticker: str, now,
                       buffer_minutes: int = CLOSE_BUFFER_MINUTES) -> Tuple[List, List]:
    """(kept, dropped)：dates 可為字串或 Timestamp；以 ISO 日期字串比較。順序保持不變。"""
    lf = last_final_date(yahoo_ticker, now, buffer_minutes)
    kept, dropped = [], []
    for d in dates:
        s = d.strftime("%Y-%m-%d") if hasattr(d, "strftime") else str(d)[:10]
        (kept if s <= lf else dropped).append(d)
    return kept, dropped


def drop_unfinal_rows(df, yahoo_ticker: str, now, buffer_minutes: int = CLOSE_BUFFER_MINUTES):
    """pandas DataFrame／Series（DatetimeIndex）→ (只留已定案列的物件, 被拿掉的日期清單)。"""
    lf = last_final_date(yahoo_ticker, now, buffer_minutes)
    if df is None or len(df) == 0:
        return df, []
    idx = df.index.strftime("%Y-%m-%d")
    mask = idx <= lf
    dropped = list(idx[~mask])
    return df[mask], dropped
