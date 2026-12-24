import yfinance as yf
import pandas as pd
import os
import sys
import datetime as _dt
import listing_guard
import eod_eligibility
import ust_bill_rates

# 2026-12-12（EOD eligibility）：整個 run 用同一個「現在」判斷哪些日線已定案；
# 還沒收盤（＋緩衝）的那一根不寫入。行事曆不可用 → 下方 fail closed，整個 run 不 commit。
RUN_NOW_UTC = _dt.datetime.now(_dt.timezone.utc)
EOD_DROPPED = []      # (檔名, [被拿掉的日期])，只記錄、印出
RESTORED_ROWS = []    # (代號, [Yahoo 整列沒回傳、保留既有有效收盤的日期])，只記錄、印出（2026-12-24）
RESTORE_WINDOW_SESSIONS = 15   # 與 MAS price_patch／data_refresh 的檢查窗相同
RESTORE_BASIS_TOLERANCE = 1e-4 # 前一個共同日期的新舊值相差超過這個比例＝還原基準變了（除息／分割），不沿用舊值
KEPT_ON_MISSING = []  # (代號, [Yahoo 回傳空值、保留既有有效收盤的日期])，只記錄、印出

# 2026-10-17 WL-006：台股入庫被 listing_guard 拒絕的標的（不寫檔）。非空 → 最後非零結束，
# Action 的 commit/push 步驟不會執行，既有 production CSV 原封不動。
LISTING_REFUSALS = []
# v2.1：官方名冊通過驗證、但追蹤中的股票不在名冊 → 待 Owner 確認，本次拒絕這些代號（不靠舊 cache 放行）
PENDING_EXIT_TICKERS = set()

tickers_tw = [
    "2301.TW","2303.TW","2308.TW","2317.TW","2327.TW",
    "2330.TW","2345.TW","2357.TW","2382.TW","2383.TW",
    "3017.TW","3231.TW","3711.TW","6669.TW","2379.TW",
    "2395.TW","2454.TW","3008.TW","3034.TW","4938.TW",
    "2059.TW","3653.TW","3661.TW","0050.TW","0053.TW","0055.TW",
    "00679B.TW",
    # 2026-08 rotation 新進（見 universe_2026-08-31_v2_rotation.json）:
    "2344.TW","2360.TW","2368.TW","2408.TW","2449.TW",
    # 3037.TW／7769.TW：本輪 Owner Override／mechanical eligibility 排除，不在有效母池內，
    # 但仍在市場上、仍需要價格追蹤（3037 為 Owner Override 候選標的；7769 為未來可能滿足
    # signal eligibility 的新股），故不從此列表移除：
    "3037.TW","7769.TW",
    # 2026-09 Top60 production migration 新進（見 universe_TBD_v3_top60_migration.json，
    # rank 21-60，套用同一份 7769 listing_guard／3037 owner override 後的最終名單；
    # 32 檔，全部現存股，price_patch/backfill 已對每檔逐筆檢查過起點）:
    "3443.TW","8046.TW","6770.TW","3665.TW","2313.TW",
    "3036.TW","2404.TW","3481.TW","3044.TW","2337.TW",
    "4958.TW","3533.TW","6239.TW","6515.TW","6442.TW",
    "2356.TW","2376.TW","3189.TW","2324.TW","6139.TW",
    "2409.TW","2347.TW","3702.TW","6805.TW","8210.TW",
    "2474.TW","6415.TW","6789.TW","3706.TW","6781.TW",
    "5269.TW","2385.TW",
]

tickers_us = [
    "QQQ","TLT","GLD","HGER","DBMF","CTA",
    "BTAL","XLE","SPY","XLP","XLV","IEF",
    "ALLW","BRK-B",
    "CSNDX.SW","IGLN.L","IUES.L","DTLA.L","IUHC.L",
    # 2026-10-14 MAS vehicle migration（vehicle_registry.py）：DBMFE＝structural MF 執行載具
    # （Euronext Paris, EUR），QBTL＝BTAL-like S5 base 載具（TSX, CAD）。存當地幣報價，
    # USD 換算在 MAS 消費端用下方 EURUSD=X／CADUSD=X（FX Production Data Contract）。
    "DBMFE.PA","QBTL.TO",
    # 2026-12 CDA（conditional equity composition rule，MAS cda_rule.py）：
    #   UUP     ＝ sensor 觀測資產（美股掛牌、USD；不是排名資產、不是持有載具）。GLD 早已在上面。
    #   IUCS.L  ＝ XLP role 的執行載具（iShares S&P 500 Consumer Staples Sector UCITS ETF，
    #             ISIN IE00B40B8R38，LSE USD 線）。XLV role 的 IUHC.L 已在上面。
    "UUP","IUCS.L",
]
# 2026-07：新增 IUHC.L — CDE_XLV pilot execution vehicle（spec v1.5 §4.1，XLV→IUHC）。
# 註：TWD=X 已移出 yfinance 清單，改由下方 update_twd_fx() 以 CBC 增量合併更新。
# 2026-07-03 切換：yfinance TWD=X 序列有系統性壞 tick（round-trip 型 84 天 +
# 2011-10 除誤值災難級錯誤），來源換為央行公布之台北外匯經紀收盤匯率。
# 見 2026-07-03_fx_source_switch_cbc_notes.md。

# yfinance 需要交易所後綴才能下載，但存檔時統一格式，讓 PnL engine 找得到
yf_rename = {
    "CSNDX.SW":  "CSNDX",
    "IGLN.L":    "IGLN",
    "IUES.L":    "IUES",
    "DTLA.L":    "DTLA",
    "IUHC.L":    "IUHC",
    "IUCS.L":    "IUCS",
    "DBMFE.PA":  "DBMFE",
    "QBTL.TO":   "QBTL",
    "00679B.TWO": "00679B.TW",
}

os.makedirs("tw", exist_ok=True)
os.makedirs("us", exist_ok=True)

def download_adj_close(ticker, folder):
    if folder == "tw":
        if ticker in PENDING_EXIT_TICKERS:
            print(f"⛔ REFUSED {ticker}: {listing_guard.PENDING_TRACKED_EXIT} — 追蹤股票退出官方名冊，待 Owner 確認（既有檔案不動）")
            LISTING_REFUSALS.append((ticker, listing_guard.PENDING_TRACKED_EXIT, "追蹤股票退出官方名冊，待 Owner 確認"))
            return
        # 先確認上市日身分（只讀已驗證 cache，不連網）。無法確認 → 不下載、不寫檔、記錄拒絕。
        try:
            listing_guard.ingestion_cutoff(ticker)
        except listing_guard.ListingGuardRefusal as e:
            print(f"⛔ REFUSED {ticker}: {e.status} — {e.reason}（既有檔案不動）")
            LISTING_REFUSALS.append((ticker, e.status, e.reason))
            return
    print("Downloading", ticker)
    df = yf.download(ticker, start="2000-01-01", auto_adjust=True)
    if df.empty:
        print("⚠ No data:", ticker)
        return
    df = df[["Close"]]            # auto_adjust=True → Close = Adjusted Close
    # 2026-12-12：只保留已定案的日線（交易所 session 收盤＋緩衝已過）。尾端還在交易中的那一根
    # 不寫入；下一次在收盤後執行時，整份重抓會自然寫入定案值（既有盤中列也會被覆蓋）。
    df, dropped = eod_eligibility.drop_unfinal_rows(df, ticker, RUN_NOW_UTC)
    if dropped:
        print(f"  ↳ EOD：{ticker} 尚未定案的日期不寫入：{dropped}")
        EOD_DROPPED.append((ticker, dropped))
    if df.empty:
        print("⚠ No final data:", ticker)
        return
    df.rename(columns={"Close": "AdjClose"}, inplace=True)
    # 興櫃／上市資料語意防呆：台股標的（folder=="tw"）依已驗證官方上市日，
    # 把上市日之前的列砍掉（yfinance 對興櫃轉上市股回傳的是無接縫連續序列，
    # 上市前後價格形成機制不同，不能被當成同一段「上市後歷史」）。
    # ETF 為已驗證不適用、原樣；無法確認的標的在上面已被拒絕，走不到這裡。
    # 非台股（US/UCITS）不經過這段。見 listing_guard.py v2。
    if folder == "tw":
        before = len(df)
        df, listing_date = listing_guard.truncate_pre_listing(df, ticker)
        if listing_date:
            removed = before - len(df)
            if removed > 0:
                print(f"  ↳ 上市日 {listing_date}，砍除上市前 {removed} 筆興櫃期間資料")
    save_name = yf_rename.get(ticker, ticker)
    # 2026-12-12（promotion 驗收發現的缺陷）：Yahoo 偶爾對已定案的日期回傳空值（例：週六早上 12/11 的台股與
    # LSE／SIX／Euronext 線）。整份重寫會把 repo 裡原本有效的收盤覆蓋成空白。缺值不是更正：同一日期新下載為空、
    # 既有檔案是正的有限數時，保留既有值（只限新下載裡出現的日期；不新增日期、不改有值的日期）。
    kept = _keep_existing_on_missing(df, f"{folder}/{save_name}.csv")
    if kept:
        print(f"  ↳ Yahoo 回傳空值，保留既有有效收盤：{kept}")
        KEPT_ON_MISSING.append((ticker, kept))
    # 2026-12-24：Yahoo 也會「整列不回傳」已定案的交易日（連空值都沒有），整份重寫同樣會把既有的有效收盤抹掉。
    df, restored = _restore_dropped_rows(df, f"{folder}/{save_name}.csv", ticker, kept)
    if restored:
        print(f"  ↳ Yahoo 沒有回傳這些交易日，保留既有有效收盤：{restored}")
        RESTORED_ROWS.append((ticker, restored))
    df.to_csv(f"{folder}/{save_name}.csv")
    print("Saved:", folder, save_name)


def _existing_valid_closes(path):
    """既有檔案裡正的有限數：{日期: 收盤}。"""
    existing = {}
    with open(path, encoding="utf-8") as f:
        for i, line in enumerate(f):
            if i < 3:
                continue
            p = line.strip().split(",")
            if len(p) >= 2 and p[0][:4].isdigit() and p[1].strip():
                try:
                    v = float(p[1])
                except ValueError:
                    continue
                if v > 0 and v != float("inf"):
                    existing[p[0][:10]] = v
    return existing


def _basis_unchanged(new, existing, d, kept=()):
    """d 之前最近一個「新下載與既有檔案都有效」的日期，兩邊的值是否相同（RESTORE_BASIS_TOLERANCE）。不同＝還原基準變了
    （除息／分割後 Yahoo 重算整段歷史），既有值不能接進新序列。沒有可比的日期＝無法證明 → False。
    kept＝剛由既有檔填回的日期，本身就是舊值，不能拿來作證。兩條保留既有值的路徑共用這一個判斷。"""
    common = [x for x in new if x < d and x in existing and x not in kept]
    if not common:
        return False, None
    p = max(common)
    return abs(new[p] / existing[p] - 1.0) <= RESTORE_BASIS_TOLERANCE, p


def _keep_existing_on_missing(df, path):
    """df（單欄 AdjClose，DatetimeIndex）裡為空的日期，若既有檔案同一日期是正的有限數、且還原基準沒變，就填回既有值。
    基準變了就留空（MAS 端會補值或 REVIEW），不把舊基準的價格接進新序列。回傳填回的日期。"""
    if not os.path.exists(path) or df is None or len(df) == 0:
        return []
    existing = _existing_valid_closes(path)
    col = df.columns[0]
    new = {i.strftime("%Y-%m-%d"): float(v) for i, v in df[col].dropna().items()}
    kept = []
    for idx in df.index[df[col].isna()]:
        d = idx.strftime("%Y-%m-%d")
        if d not in existing:
            continue
        ok, p = _basis_unchanged(new, existing, d)
        if not ok:
            print(f"  ⚠ {path} {d}：Yahoo 回傳空值，但還原基準已改變或無法比對（{p}），不沿用既有值")
            continue
        df.loc[idx, col] = existing[d]
        kept.append(d)
    return kept


def _restore_dropped_rows(df, path, ticker, kept=()):
    """最近 RESTORE_WINDOW_SESSIONS 個已定案的正式交易日裡，新下載整列不見、而既有檔案同一日期是正的有限數 → 保留既有值。
    只在新下載第一天之後（不動 listing_guard 砍掉的上市前資料）、該代號所屬交易所的交易日、還原基準沒變時才保留；
    kept＝剛由既有檔填回的日期，不能拿來驗還原基準（它就是舊值）。不發明任何值，不碰既有檔案也沒有的日期（那是 MAS 端 REVIEW／備援的事）。回傳 (df, 保留的日期)。"""
    if not os.path.exists(path) or df is None or len(df) == 0:
        return df, []
    existing = _existing_valid_closes(path)
    col = df.columns[0]
    new = {i.strftime("%Y-%m-%d"): float(v) for i, v in df[col].dropna().items()}
    have = {i.strftime("%Y-%m-%d") for i in df.index}
    if not new:
        return df, []
    restored = []
    for d in eod_eligibility.recent_final_sessions(ticker, RUN_NOW_UTC, RESTORE_WINDOW_SESSIONS):
        if d in have or d not in existing or d <= min(have):
            continue
        ok, p = _basis_unchanged(new, existing, d, kept)
        if not ok:
            print(f"  ⚠ {ticker} {d}：Yahoo 沒有回傳，但還原基準已改變或無法比對（{p}），不沿用既有值")
            continue
        df.loc[pd.Timestamp(d), col] = existing[d]
        restored.append(d)
    return (df.sort_index(), restored) if restored else (df, [])


# ============================================================
# TWD=X：CBC（台北外匯經紀收盤匯率）增量合併
# ============================================================
# 模式：讀現有檔 → 抓 CBC 最近幾頁 → CBC 值覆蓋同日、續接新日 → 寫回。
# 歷史永遠保留，不做全量重抓（全量重抓會把已回補的 CBC 歷史洗回 yfinance）。
# CBC 全部失敗時：以 yfinance 補「檔案裡還沒有的近日」作臨時值並大聲警告；
# 臨時值在下次 CBC 成功時會被覆蓋（合併規則 = CBC 值一律優先）。

import re
import time
import urllib.request
import urllib.parse
import urllib.error
from decimal import Decimal, InvalidOperation

FX_PATH = "us/TWD=X.csv"
FX_HEADER = ["Price,AdjClose", "Ticker,TWD=X", "Date,"]
CBC_PAGE_URL = "https://www.cbc.gov.tw/tw/lp-645-1-{page}-20.html"
CBC_MAX_PAGES = 10          # 增量最多回看 10 頁 = 200 個交易日
CBC_UA = "Mozilla/5.0"

def _cbc_fetch_page(page: int) -> dict:
    """抓 CBC 一頁，回傳 {date: rate}。含 retry。日期正規化為 YYYY-MM-DD
    （注意：CBC 舊頁日期不補零，如 2019/9/5，正則必須用 \\d{1,2}）。"""
    url = CBC_PAGE_URL.format(page=page)
    html = ""
    for attempt in range(5):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": CBC_UA})
            with urllib.request.urlopen(req, timeout=40) as r:
                html = r.read().decode("utf-8", errors="replace")
            if len(html) > 10000:
                break
        except Exception:
            pass
        time.sleep(2 + attempt)
    out = {}
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.S):
        cells = [re.sub(r"<[^>]+>", "", c).strip()
                 for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", row, re.S)]
        if len(cells) == 2 and re.match(r"^\d{4}/\d{1,2}/\d{1,2}$", cells[0]):
            y, m, d = cells[0].split("/")
            try:
                out[f"{y}-{int(m):02d}-{int(d):02d}"] = float(cells[1])
            except ValueError:
                pass
    return out

def _fx_read_existing() -> dict:
    if not os.path.exists(FX_PATH):
        return {}
    rows = {}
    with open(FX_PATH) as f:
        for i, line in enumerate(f.read().splitlines()):
            if i < 3:
                continue
            parts = line.split(",")
            if len(parts) >= 2 and parts[0] and parts[1]:
                rows[parts[0]] = parts[1]
    return rows

def _fx_write(rows: dict) -> None:
    with open(FX_PATH, "w") as f:
        f.write("\n".join(FX_HEADER) + "\n")
        for d in sorted(rows):
            f.write(f"{d},{rows[d]}\n")

def update_twd_fx():
    print("Updating TWD=X from CBC (台北外匯經紀收盤匯率)")
    rows = _fx_read_existing()
    last_date = max(rows) if rows else "1900-01-01"

    cbc = {}
    for page in range(1, CBC_MAX_PAGES + 1):
        got = _cbc_fetch_page(page)
        if not got:
            break
        cbc.update(got)
        if min(got) <= last_date:   # 已覆蓋到檔案尾端，增量足夠
            break
        time.sleep(1)

    if cbc:
        for d, v in cbc.items():
            rows[d] = str(v)        # CBC 一律優先：覆蓋同日（含先前臨時值）、續接新日
        _fx_write(rows)
        print(f"Saved: {FX_PATH}  (CBC merged {len(cbc)} 筆, {min(cbc)} → {max(cbc)})")
        return

    # ---- CBC 全部失敗：yfinance 臨時補位（只補檔案裡沒有的近日）----
    print("⚠⚠ CBC 抓取全部失敗，fallback yfinance（臨時值，下次 CBC 成功會自動覆蓋）")
    try:
        df = yf.download("TWD=X", period="1mo", auto_adjust=True)
        added = 0
        fx_final = eod_eligibility.last_final_date("TWD=X", RUN_NOW_UTC)
        for idx, row in df.iterrows():
            d = idx.strftime("%Y-%m-%d")
            if d > fx_final:      # 2026-12-12：倫敦當天還沒結束的 FX 日線不當臨時值
                continue
            if d not in rows and not pd.isna(row["Close"]):
                rows[d] = str(float(row["Close"]))
                added += 1
        if added:
            _fx_write(rows)
        print(f"⚠ yfinance 臨時補 {added} 筆；來源品質未驗證，跑報告前建議先跑 price_patch 的 FX cross-check")
    except Exception as e:
        print(f"⚠ yfinance fallback 也失敗：{e}；TWD=X 本次未更新")


# ============================================================
# EURUSD=X／CADUSD=X：FX Production Data Contract（MAS 2026-10-14，Owner 核准「官方定盤＋yf 暫補」）
# ============================================================
# 慣例：兩個檔都是「1 單位外幣 = 多少 USD」（與 yfinance EURUSD=X／CADUSD=X 同向）。
#   EURUSD=X  官方＝ECB euro reference rate USD/EUR（EXR.D.USD.EUR.SP00.A，14:15 CET）
#   CADUSD=X  官方＝Bank of Canada FXUSDCAD（CAD per USD）取倒數
# 合併規則（同 CBC→TWD=X 的精神，另加暫補追蹤）：
#   1. 官方值一律優先：覆蓋同日（含先前暫補值）、續接新日。
#   2. 暫補只放在「最後一筆官方日期之後」且檔裡還沒有值的日子，來源 yfinance close，
#      日期記在 us/fx_contract_provenance.json 的 provisional_dates。
#   3. 某暫補日期已落在最後官方日期之前、但官方當天沒公布（官方休市）→ 刪掉該暫補列，
#      讓消費端用前一筆官方值（ffill），不讓暫補值永久佔住官方休市日。
#   4. 官方全部抓不到 → 只做第 2 步並大聲警告；下次官方成功即覆蓋。
# MAS 端（vehicle_registry.py）缺檔／缺值／超過 4 個工作日未更新一律 fail closed。

import json
import hashlib
from datetime import date, timedelta

FX_CONTRACT = {
    "EURUSD=X": {"official": "ecb"},
    "CADUSD=X": {"official": "boc"},
}
FX_PROVENANCE_PATH = "us/fx_contract_provenance.json"
FX_CONTRACT_HISTORY_START = "2017-01-03"     # BoC valet 序列起點；ECB 亦涵蓋
FX_OFFICIAL_LOOKBACK_DAYS = 45

def _fx_rows_read(path: str) -> dict:
    if not os.path.exists(path):
        return {}
    rows = {}
    with open(path) as f:
        for i, line in enumerate(f.read().splitlines()):
            if i < 3:
                continue
            parts = line.split(",")
            if len(parts) >= 2 and parts[0] and parts[1]:
                rows[parts[0]] = parts[1]
    return rows

def _fx_rows_write(path: str, ticker: str, rows: dict) -> None:
    with open(path, "w") as f:
        f.write("\n".join(["Price,AdjClose", f"Ticker,{ticker}", "Date,"]) + "\n")
        for d in sorted(rows):
            f.write(f"{d},{rows[d]}\n")

def _http_get(url: str) -> str:
    last = None
    for attempt in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "MAS-data/1.0"})
            with urllib.request.urlopen(req, timeout=40) as r:
                return r.read().decode("utf-8", errors="replace")
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 + attempt)
    raise RuntimeError(f"GET failed: {url}: {last}")

def _fetch_ecb_usd_per_eur(start: str) -> dict:
    url = ("https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A"
           f"?startPeriod={start}&format=csvdata")
    import csv as _csv, io as _io
    out = {}
    for r in _csv.DictReader(_io.StringIO(_http_get(url))):
        d, v = r.get("TIME_PERIOD", ""), r.get("OBS_VALUE", "")
        try:
            fv = float(v)
        except ValueError:
            continue
        if re.match(r"^\d{4}-\d{2}-\d{2}$", d) and fv > 0:
            out[d] = fv
    return out

def _fetch_boc_usd_per_cad(start: str) -> dict:
    url = f"https://www.bankofcanada.ca/valet/observations/FXUSDCAD/json?start_date={start}"
    data = json.loads(_http_get(url))
    out = {}
    for o in data.get("observations", []):
        d = o.get("d", "")
        try:
            usdcad = float((o.get("FXUSDCAD") or {}).get("v"))
        except (TypeError, ValueError):
            continue
        if usdcad > 0:
            out[d] = 1.0 / usdcad
    return out

def update_contract_fx():
    prov = {}
    if os.path.exists(FX_PROVENANCE_PATH):
        try:
            prov = json.load(open(FX_PROVENANCE_PATH))
        except Exception:  # noqa: BLE001
            prov = {}
    for ticker, cfg in FX_CONTRACT.items():
        path = f"us/{ticker}.csv"
        rows = _fx_rows_read(path)
        meta = prov.get(ticker, {"provisional_dates": [], "last_official": None})
        provisional = set(meta.get("provisional_dates", []))
        start = FX_CONTRACT_HISTORY_START if not rows else \
            (date.fromisoformat(max(rows)) - timedelta(days=FX_OFFICIAL_LOOKBACK_DAYS)).isoformat()
        official = {}
        try:
            official = _fetch_ecb_usd_per_eur(start) if cfg["official"] == "ecb" else _fetch_boc_usd_per_cad(start)
        except Exception as e:  # noqa: BLE001
            print(f"⚠⚠ {ticker}: 官方來源抓取失敗（{e}）——只做 yfinance 暫補，下次官方成功會覆蓋")
        for d, v in official.items():
            rows[d] = repr(float(v))
            provisional.discard(d)
        last_off = max([meta.get("last_official") or "1900-01-01"] + list(official))
        # 規則 3：官方已走過但當天沒公布的暫補列 → 刪除
        for d in sorted(provisional):
            if d <= last_off and d not in official:
                rows.pop(d, None)
                provisional.discard(d)
        # 規則 2：最後官方日期之後的近日暫補
        try:
            df = yf.download(ticker, period="1mo", auto_adjust=True, progress=False)
            if df is not None and not df.empty:
                close = df["Close"]
                if hasattr(close, "columns"):
                    close = close.iloc[:, 0]
                fx_final = eod_eligibility.last_final_date(ticker, RUN_NOW_UTC)
                for idx, v in close.items():
                    d = idx.strftime("%Y-%m-%d")
                    if d > fx_final:  # 2026-12-12：倫敦當天還沒結束的 FX 日線不當暫補值
                        continue
                    if d > last_off and d not in rows and not pd.isna(v) and float(v) > 0:
                        rows[d] = repr(float(v))
                        provisional.add(d)
        except Exception as e:  # noqa: BLE001
            print(f"⚠ {ticker}: yfinance 暫補失敗（{e}）")
        if rows:
            _fx_rows_write(path, ticker, rows)
        prov[ticker] = {"official_source": cfg["official"], "last_official": None if last_off == "1900-01-01" else last_off,
                        "provisional_dates": sorted(provisional)}
        print(f"Saved: {path}  (official {len(official)} 筆, last_official={prov[ticker]['last_official']}, "
              f"provisional={prov[ticker]['provisional_dates']})")
    with open(FX_PROVENANCE_PATH, "w") as f:
        json.dump(prov, f, indent=1, sort_keys=True)


# ============================================================
# DTB3：3-Month Treasury Bill Secondary Market Rate, Discount Basis（MAS CDA sensor 的現金基準）
# ============================================================
# Production Data Contract（Owner 2026-12-16 22:35 核准「DTB3 資料來源簡化」；取代 2026-12-06 O2 的 FRED 單一來源）：
#   - 主來源＝美國財政部 Daily Treasury Bill Rates 的 13 週 bank discount，經 EODHD /api/ust/bill-rates
#     （tenor 13WK、欄位 discount）。它與 FRED DTB3（H.15）是同一個公布數：2005-01-03 至 2026-12-14 共
#     5,491 個共同觀測日完全相同；財政部當天公布，H.15／FRED 隔天轉載。
#   - FRED DTB3 留作對照（本檔仍走 FRED 正式 API，金鑰 FRED_API_KEY）：抓不到、還沒發布都不影響更新；
#     永遠不用 FRED 補財政部沒有的日期。
#   - 整套規則只有一份實作：ust_bill_rates.refresh（本 repo 與 MAS corpus 各一份、逐位元相同）。MAS 月末
#     Step 0 的 price_patch 呼叫同一個函式，所以上游與執行期寫出的位元組相同。
#   - 既有的已確認數值不改寫；只在檔尾附加財政部的新觀測，兩個觀測之間沒有觀測的平日寫成空值列（與
#     原序列的寫法相同）。不 forward fill、不設容忍區間。
#   - 兩個來源不一致：檔案的值不動、記入 provenance（視窗移過去之後照舊保留）；MAS 的 wrapper 顯示 REVIEW，
#     落在 CDA 感測所需觀測上時由 cda_rule BLOCK；沒有例外登記。
#   - 沒有通過驗證的既有一組（CSV 與 provenance 的 sha256 對得上）時不寫、不重建歷史；歷史復原是明確的
#     復原流程（從本 repo 的歷史還原最後一組有效的檔），不是每日更新的工作。
#   - 金鑰只從環境變數讀（GitHub Actions secrets：EODHD_API_KEY、FRED_API_KEY）；不寫死、不進 log、例外
#     訊息、provenance、commit。缺 EODHD 金鑰或抓取／驗證失敗 → 保留既有兩個檔、印經過清理的警告、
#     不讓整個 Action 失敗（價格照常更新）；MAS 月末若因此缺所需觀測，Step 0 會再抓一次，仍缺就 BLOCK。
#   - 放在 rates/DTB3.csv（schema 不變：observation_date,DTB3；百分比、discount basis、兩位小數）。
#   - rates/_dtb3_provenance.json 照實記錄：provider US_TREASURY、distributor EODHD、端點、請求語意
#     （不含金鑰）、哪些列承自先前的 FRED 檔、哪些列來自財政部、FRED 對照結果、抓取時間、雜湊。
EODHD_API_KEY_ENV = ust_bill_rates.EODHD_API_KEY_ENV
DTB3_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=DTB3"           # PUBLIC_CSV（本檔不使用）
DTB3_API_ENDPOINT = "https://api.stlouisfed.org/fred/series/observations"      # AUTHENTICATED_API（FRED 對照用）
DTB3_API_REQUEST = {"series_id": "DTB3", "file_type": "json", "units": "lin", "sort_order": "asc"}
DTB3_API_PAGE_LIMIT = 100000                                                   # FRED API 單頁上限
FRED_API_KEY_ENV = "FRED_API_KEY"
DTB3_PATH = "rates/DTB3.csv"
DTB3_PROVENANCE_PATH = "rates/_dtb3_provenance.json"
DTB3_HEADER = "observation_date,DTB3"


def _parse_dtb3(text: str) -> list:
    """FRED CSV → [(date_str, value_str)]；結構不對就 raise。value_str 為 '' 表示 FRED 空值。
    數值必須是有限實數（NaN／inf／-inf 一律拒絕——float('nan')、float('inf') 都能通過 float()，
    所以要另外檢查）。不對利率設任何經濟上下限。"""
    lines = [ln.strip() for ln in text.replace("\r", "").split("\n") if ln.strip()]
    if not lines or lines[0] != DTB3_HEADER:
        raise ValueError(f"unexpected header {lines[0] if lines else ''!r}")
    rows, prev = [], None
    for ln in lines[1:]:
        parts = ln.split(",")
        if len(parts) != 2:
            raise ValueError(f"malformed row {ln!r}")
        d, v = parts[0].strip(), parts[1].strip()
        if len(d) != 10:
            raise ValueError(f"malformed observation_date {d!r}")
        date.fromisoformat(d)                      # raises on a bad date
        if prev is not None and d <= prev:
            raise ValueError(f"dates not strictly increasing at {d}")
        if v not in ("", "."):
            x = float(v)                           # raises on a non-numeric value
            if x != x or x in (float("inf"), float("-inf")):
                raise ValueError(f"non-finite DTB3 value {v!r} at {d}")
        rows.append((d, "" if v == "." else v))
        prev = d
    if len(rows) < 10000:                          # 序列自 1954 年起；殘缺回應不得覆寫
        raise ValueError(f"only {len(rows)} rows — truncated response")
    return rows


def _replace_dtb3_pair(csv_bytes: bytes, prov_bytes: bytes, expected_sha256: str):
    """把 rates/DTB3.csv 與 rates/_dtb3_provenance.json 當成一組換上。回傳 (status, reason)：
    "ok"｜"write_failed"（舊的一組已逐位元還原）｜"write_failed_unrestored"（還原本身也失敗；
    兩檔 sha256 對不上，MAS 讀取端會拒用，直到下一次成功抓取寫出一致的一組）。
    換上前先保留舊的兩份內容；任一步失敗（任一次 os.replace 或寫入後讀回比對）都還原並驗證。
    程序在兩次 os.replace 之間被中斷時無法在這裡還原，但讀取端的 sha256 檢查會擋下。"""
    paths = (DTB3_PATH, DTB3_PROVENANCE_PATH)
    old = {}
    for p in paths:
        if os.path.isfile(p):
            with open(p, "rb") as f:
                old[p] = f.read()
        else:
            old[p] = None
    tmp = {p: p + ".tmp" for p in paths}

    def _write(path, data):
        with open(path, "wb") as f:
            f.write(data); f.flush(); os.fsync(f.fileno())

    def _read(path):
        with open(path, "rb") as f:
            return f.read()

    def _pair_ok():
        try:
            if hashlib.sha256(_read(DTB3_PATH)).hexdigest() != expected_sha256:
                return False
            return json.loads(_read(DTB3_PROVENANCE_PATH).decode("utf-8")).get("sha256") == expected_sha256
        except Exception:  # noqa: BLE001
            return False

    try:
        if hashlib.sha256(csv_bytes).hexdigest() != expected_sha256:
            raise OSError("DTB3.csv bytes do not match the provenance sha256")
        _write(tmp[DTB3_PATH], csv_bytes)
        _write(tmp[DTB3_PROVENANCE_PATH], prov_bytes)
        os.replace(tmp[DTB3_PROVENANCE_PATH], DTB3_PROVENANCE_PATH)
        os.replace(tmp[DTB3_PATH], DTB3_PATH)
        if not _pair_ok():
            raise OSError("read-back: DTB3.csv / provenance pair does not match after replacement")
        return "ok", None
    except Exception as e:  # noqa: BLE001
        reason = f"{type(e).__name__}: {str(e)[:160]}"
        for t in tmp.values():
            try:
                if os.path.exists(t):
                    os.remove(t)
            except OSError:
                pass
        restored = True
        for p in paths:
            try:
                if old[p] is None:
                    if os.path.exists(p):
                        os.remove(p)
                elif not os.path.isfile(p) or _read(p) != old[p]:
                    _write(p + ".restore", old[p])
                    os.replace(p + ".restore", p)
                restored = restored and ((not os.path.exists(p)) if old[p] is None else _read(p) == old[p])
            except Exception:  # noqa: BLE001
                restored = False
        return ("write_failed" if restored else "write_failed_unrestored"), reason


class DTB3AcquisitionError(Exception):
    """抓取失敗；訊息一律經過清理，不含金鑰、不含帶金鑰的請求網址。"""


def _redact(text, key) -> str:
    text = str(text)
    if key:
        text = text.replace(key, "<redacted>")
    return re.sub(r"(api_key=)[^&\s'\"]+", r"\1<redacted>", text)


def _fred_api_get_json(params: dict, key: str) -> dict:
    """FRED API GET（帶金鑰）→ dict。任何錯誤都轉成 DTB3AcquisitionError，訊息不含網址與金鑰；
    4xx（429 除外）不重試（金鑰錯、參數錯重試也不會好）。"""
    url = DTB3_API_ENDPOINT + "?" + urllib.parse.urlencode({**params, "api_key": key})
    last = None
    for attempt in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "MAS-data/1.0"})
            with urllib.request.urlopen(req, timeout=40) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            try:
                body = e.read()[:300].decode("utf-8", errors="replace")
            except Exception:  # noqa: BLE001
                body = ""
            last = f"HTTP {e.code}: {_redact(body, key)}"
            if 400 <= e.code < 500 and e.code != 429:
                break
        except Exception as e:  # noqa: BLE001
            last = f"{type(e).__name__}: {_redact(e, key)}"
        time.sleep(2 + attempt)
    raise DTB3AcquisitionError(f"FRED API request failed ({_redact(last, key)})")


def _published_decimal(v: str, d: str) -> str:
    """API 數值字串 → fredgraph CSV 的發布表示法（恰好兩位小數）。只改寫法、不改數值：
    API 給 "1.330"、"1.3"、"5"，fredgraph CSV 給 "1.33"、"1.30"、"5.00"（2026-12-07 全 19,024 列比對：
    數值 0 差異）。第三位以後若有非零數字就拒絕（不四捨五入、不換算）。"." → ""（FRED 空值）。"""
    if v == ".":
        return ""
    try:
        x = Decimal(v)
    except InvalidOperation:
        raise DTB3AcquisitionError(f"non-numeric FRED API value at {d}") from None
    if not x.is_finite():
        raise DTB3AcquisitionError(f"non-finite FRED API value at {d}")
    q = x.quantize(Decimal("0.01"))
    if q != x:
        raise DTB3AcquisitionError(f"FRED API value at {d} has more than two decimals of precision — not representable "
                                   f"in the published CSV format without rounding")
    return f"{q:.2f}"


def _same_value(a: str, b: str) -> bool:
    """修訂判斷用：兩個觀測值是否相同（空值＝空值；數值以 Decimal 比較，不受寫法影響）。"""
    if a == "" or b == "":
        return a == b
    return Decimal(a) == Decimal(b)


def _fetch_dtb3_api(api_get=None, env=None):
    """FRED API 全歷史 → (fredgraph 格式的 CSV 文字, 不含金鑰的回應中繼資料)。
    分頁直到取回的筆數等於回應宣告的 count；每頁的單位、排序、版本期間必須一致；
    "." → 空欄位、數值以 fredgraph CSV 的兩位小數寫法呈現（_published_decimal；數值不變，多出的精度即拒絕）。"""
    env = os.environ if env is None else env
    key = str(env.get(FRED_API_KEY_ENV, "") or "").strip()
    if not key:
        raise DTB3AcquisitionError(f"{FRED_API_KEY_ENV} is not set — authenticated FRED API not attempted")
    get = api_get or _fred_api_get_json
    obs, offset, pages, head = [], 0, 0, None
    while True:
        d = get({**DTB3_API_REQUEST, "limit": DTB3_API_PAGE_LIMIT, "offset": offset}, key)
        pages += 1
        if not isinstance(d, dict) or not isinstance(d.get("observations"), list) or not isinstance(d.get("count"), int):
            raise DTB3AcquisitionError("FRED API response has no observations list / integer count")
        this = {k: d.get(k) for k in ("units", "sort_order", "realtime_start", "realtime_end", "count")}
        if this["units"] != "lin" or this["sort_order"] != "asc":
            raise DTB3AcquisitionError(f"FRED API response semantics differ from the request (units={this['units']!r}, sort_order={this['sort_order']!r})")
        if head is None:
            head = this
        elif this != head:
            raise DTB3AcquisitionError("FRED API pages disagree on count / vintage — response not from one consistent snapshot")
        page = d["observations"]
        obs.extend(page)
        if len(obs) >= head["count"] or not page or pages >= 20:
            break
        offset += len(page)
    if len(obs) != head["count"]:
        raise DTB3AcquisitionError(f"FRED API returned {len(obs)} observations, count says {head['count']} — incomplete")
    lines = [DTB3_HEADER]
    for o in obs:
        if not isinstance(o, dict) or not isinstance(o.get("date"), str) or not isinstance(o.get("value"), str):
            raise DTB3AcquisitionError("FRED API observation without string date / value")
        if o.get("realtime_start", head["realtime_start"]) > head["realtime_end"]:
            raise DTB3AcquisitionError(f"FRED API observation {o['date']} outside the response vintage")
        v = o["value"].strip()
        if "," in v or "," in o["date"]:
            raise DTB3AcquisitionError(f"malformed FRED API observation {o['date']!r}")
        lines.append(f"{o['date'].strip()},{_published_decimal(v, o['date'])}")
    meta = {"count": head["count"], "pages": pages, "realtime_start": head["realtime_start"],
            "realtime_end": head["realtime_end"], "units": head["units"], "sort_order": head["sort_order"]}
    return "\n".join(lines) + "\n", meta


def update_dtb3(api_get=None, env=None, primary_get=None, now=None):
    """rates/DTB3.csv ＋ rates/_dtb3_provenance.json 的每日更新（2026-12-16 起）。
    主來源＝美國財政部 13 週 bank discount（經 EODHD）；FRED DTB3 只作對照。規則全部在
    ust_bill_rates.refresh（與 MAS price_patch 共用）；本函式只負責備妥輸入與成對寫檔：
      - 既有的一組（CSV＋provenance）雜湊對得上才當成基底；對不上或不存在 → 不寫、不重建（base_unavailable）
      - EODHD 金鑰缺、抓取失敗、回應不完整或結構不對、回應比既有檔舊 → 不寫、既有兩個檔原封不動
      - FRED 金鑰缺、抓不到、還沒發布 → 照常更新，provenance 記為對照無法取得／尚未發布
      - 兩個來源不一致 → 檔案的值不動，逐筆記入 provenance，印警告
    CSV 與 provenance 由 _replace_dtb3_pair 當成一組換上（失敗即還原舊的一組並驗證）。回傳狀態字串
    （供測試；主程式不看）。api_get / env / primary_get / now 只供測試注入。"""
    os.makedirs("rates", exist_ok=True)
    env = os.environ if env is None else env
    fred_key = str(env.get(FRED_API_KEY_ENV, "") or "").strip()
    eodhd_key = str(env.get(EODHD_API_KEY_ENV, "") or "").strip()
    existing_text, existing_prov = None, None
    if os.path.exists(DTB3_PATH):
        try:
            raw = open(DTB3_PATH, "rb").read()
            prov0 = json.loads(open(DTB3_PROVENANCE_PATH, encoding="utf-8").read())
            if isinstance(prov0, dict) and prov0.get("sha256") == hashlib.sha256(raw).hexdigest():
                existing_text, existing_prov = raw.decode("utf-8"), prov0
            else:
                print(f"⚠ 既有 {DTB3_PATH} 與 {DTB3_PROVENANCE_PATH} 的 sha256 對不上——不當成基底")
        except Exception as e:  # noqa: BLE001
            print(f"⚠ 既有 {DTB3_PATH}／provenance 讀不到（{type(e).__name__}）——不當成基底")
    reference_text, reference_error = None, None
    try:
        reference_text, _ = _fetch_dtb3_api(api_get=api_get, env=env)
    except Exception as e:  # noqa: BLE001 — 對照來源永遠不是必要條件
        reference_error = _redact(e, fred_key)[:200]
    res = ust_bill_rates.refresh(
        existing_text, existing_prov, eodhd_key, now or _dt.datetime.now(_dt.timezone.utc),
        writer="data repo update.py update_dtb3()", http_get=primary_get,
        reference_text=reference_text, reference_error=reference_error,
        reference_info={"source": DTB3_API_ENDPOINT, "acquisition_method": "AUTHENTICATED_API"})
    status = res["status"]
    if status != ust_bill_rates.STATUS_REFRESHED:
        print(f"⚠ DTB3（財政部經 EODHD）未更新：{status} — {ust_bill_rates.redact(res.get('reason'), eodhd_key)} "
              f"— 保留既有 {DTB3_PATH}，不覆寫")
        return status
    body, prov = res["body"], res["provenance"]
    wstatus, reason = _replace_dtb3_pair(body.encode("utf-8"),
                                         json.dumps(prov, indent=1, sort_keys=True, allow_nan=False).encode("utf-8"),
                                         prov["sha256"])
    if wstatus != "ok":
        print(f"⚠ DTB3 寫檔失敗：{reason} — " + ("既有兩個檔已還原，原封不動" if wstatus == "write_failed"
              else "還原也失敗；兩檔 sha256 對不上時 MAS 會拒用，直到下一次成功更新"))
        return wstatus
    ref = prov["reference_check"]
    print(f"Saved: {DTB3_PATH}  ({prov['rows']} rows, {prov['first_observation']} → {prov['last_observation']}; "
          f"appended from Treasury: {prov['appended_rows']}; FRED reference: {ref['status']}"
          + (f" through {ref.get('reference_last_observation')}" if ref.get("reference_last_observation") else "")
          + (f" ({ref.get('reason')})" if ref.get("status") == "unavailable" else "") + ")")
    if res["unresolved_discrepancies"]:
        print(f"⚠ DTB3：兩個來源有 {res['unresolved_discrepancies']} 筆未釐清的不一致（{res['unresolved_dates']}）"
              f"——檔案的值沒有改寫，已記入 {DTB3_PROVENANCE_PATH}")
    return status


if __name__ == "__main__":
    # 2026-12-12：先確認收盤判斷可用（pinned exchange_calendars）。不可用 → 不下載、不寫任何檔，
    # 非零結束，Action 不 commit（既有 repo 原封不動）。
    try:
        for _probe in ("QQQ", "IUES.L", "CSNDX.SW", "DBMFE.PA", "QBTL.TO", "0050.TW", "TWD=X"):
            eod_eligibility.last_final_date(_probe, RUN_NOW_UTC)
    except eod_eligibility.EodEligibilityError as e:
        print(f"⛔⛔ EOD eligibility 無法判斷（{e}）——本次不更新任何價格，非零結束")
        sys.exit(3)
    print(f"EOD eligibility: {eod_eligibility.EOD_ELIGIBILITY_VERSION}; run now {RUN_NOW_UTC.isoformat()}; "
          f"buffer {eod_eligibility.CLOSE_BUFFER_MINUTES} min")
    # 官方上市日刷新：抓得到且通過驗證才合併進 listing_dates_verified.json；
    # 抓不到／回應殘缺 → 沿用既有已驗證 cache（TWSE 暫時掛掉不影響日常更新）。
    refresh = listing_guard.refresh_cache(tracked=tickers_tw)
    print(refresh.summary())
    PENDING_EXIT_TICKERS.update(t for t in tickers_tw if t.rsplit(".", 1)[0] in refresh.pending_tracked_exits)
    for t in tickers_tw:
        download_adj_close(t, "tw")
    for t in tickers_us:
        download_adj_close(t, "us")
    update_twd_fx()
    update_contract_fx()
    update_dtb3()
    if EOD_DROPPED:
        print(f"EOD：{len(EOD_DROPPED)} 個檔案的尾端未定案日線未寫入（下一次收盤後執行會補上）")
    if KEPT_ON_MISSING:
        print(f"缺值不覆蓋：{len(KEPT_ON_MISSING)} 個檔案保留既有有效收盤（Yahoo 該日回傳空值）")
    if RESTORED_ROWS:
        print(f"整列缺失不覆蓋：{len(RESTORED_ROWS)} 個檔案保留既有有效收盤（Yahoo 沒有回傳該交易日）")
    if LISTING_REFUSALS or refresh.blocks_publication:
        print("⛔⛔ listing_guard 拒絕以下台股入庫（未寫檔；本次以非零結束，Action 不會 commit）：")
        for t, st, why in LISTING_REFUSALS:
            print(f"   {t}: {st} — {why}")
        sys.exit(2)
