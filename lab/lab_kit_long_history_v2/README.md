# lab_kit_long_history_v2 — IRG_LONG_HISTORY_RESEARCH_KIT_v2

`RESEARCH_ONLY` · `LAB_LONG_HISTORY` · `PROXY_CONTAINING` · `NOT_PRODUCTION_EQUIVALENT`

建立：2026-12-09（Owner 決定：黃金角色改用真的黃金，不用 CEF）。這個目錄是 Research Harness `long_history()` 的 **runtime authority**：
`howardus-web/antifragile-data` 的 `lab/lab_kit_long_history_v2/`。這個目錄的 zip 只是可攜的交付／備份鏡像，不是 authority。

## 跟 v1 差在哪

只差黃金角色。其餘七個資料檔（QQQ、VUSTX、XLE、AQR TSMOM、BTAL F1／S3、真實 BTAL 對照）是 v1 的逐位元組複本。

| | v1（`lab/lab_kit_long_history_v1`） | v2（本目錄） |
|---|---|---|
| 黃金角色 | CEF（黃金＋白銀的封閉式信託），整段歷史都用它 | 真黃金鏈：世界銀行月均價 → COMEX 黃金期貨近月 → 2004-12 起真實 GLD |
| payload identity | `cd199ce3…4686` | 見 `KIT_MANIFEST.json` |
| 用途 | 保留不動；唯一能重現 2026-10-04 26Y 研究數字的 kit | Harness LONG 的現行預設 |

v1 沒有被覆寫，仍然登記在 `long_history_universe.REGISTERED_KITS`，用 `long_data_root=<repo>/lab/lab_kit_long_history_v1` 可以照舊載入。
v1 與 v2 的結果是兩個不同的 evidence package，Harness 的 `increment()` 不會讓它們相減。

為什麼換：2005 年以後有真的 GLD 可以對照，CEF 對 GLD 的月報酬年化追蹤誤差約 10%，相關 0.92；黃金期貨近月是約 2%、0.99。
CEF 同時持有白銀，又有封閉式基金的折溢價，兩樣都不是黃金。

## 黃金角色怎麼接

`data/gold/gold_role_monthly_returns.csv` 是一條凍結的月報酬序列，每個月帶來源標籤：

| 月份 | 標籤 | 來源 | 月報酬的算法 |
|---|---|---|---|
| 1986-05 – 2000-08 | `proxy WB_AVG` | 世界銀行 Pink Sheet 黃金月均價 | 本月均價 ÷ 上月均價 − 1 |
| 2000-09 – 2004-11 | `proxy GC_F` | COMEX 黃金期貨近月（Yahoo `GC=F`）日收盤 | 本月最後一筆 ÷ 上月最後一筆 − 1（第一個基期 2000-08-31） |
| 2004-12 起 | `real GLD` | 真實 GLD 調整後收盤 | 本月最後一筆 ÷ 上月最後一筆 − 1（第一個基期 2004-11-30） |

三份原始輸入都在 `data/gold/`，`verify_kit.py` 會從原始檔把每一個月重算一次來對。

要知道的限制：

- **`proxy WB_AVG` 是近似。** 月均價不是月底價，月均對月均的變動不等於月底對月底的報酬。共同支撐區間從 1999-04 開始，所以實際進到 Harness 結果的近似月份是 1999-04 到 2000-08 這 17 個月；它們主要進回看分數，直接當持有期報酬的只有 2000-04 到 2000-08。
- **2004-12 之前沒有做費用調整。** GLD 有 0.40% 的年費，兩段 proxy 沒有。期貨序列是未調整的近月收盤，不含轉倉與保證金利息。
- **為什麼不用倫敦定盤價。** GLD 自己追蹤的是 LBMA Gold Price PM，那是最正確的來源；但它的歷史資料屬 ICE Benchmark Administration 的授權資料，不放進這個公開 repo。
- **v2 不重現 26Y 研究的數字。** 那些數字是用 CEF 算的；要重現請用 v1。v2 自己的凍結輸出在 `reference/v2_monthly_returns_frozen.csv`。

## 這不是什麼

- 不是 production 資料。production price repo（`us/`、`tw/`、`matrices/`）、production state、執行路徑都不讀這個目錄；把它整個刪掉，production 照跑。
- 不是 production 等價回測。六個角色裡四個含 proxy。
- 不是 canonical 的日頻 RS 訊號。這個宇宙是月頻，分數是 6M／12M 的月頻翻譯（`MONTHLY_6M_12M_TRANSLATION`），不是 126／252 交易日那條實作。
- 不是重開研究的理由。2026-10 SIMPLIFIED architecture research 是 HARD CLOSED；換了比較準的黃金序列本身不是 reopen trigger。

## 角色與來源

| 經濟角色 | LONG 序列 | 檔案 | 身分 |
|---|---|---|---|
| US equity | QQQ | `data/tickers/QQQ_full.csv` | 真實 QQQ |
| long Treasury | VUSTX | `data/tickers/VUSTX_full.csv` | 長債角色的 proxy，**不是 TLT** |
| energy equity | XLE | `data/tickers/XLE_full.csv` | 真實 XLE |
| gold | 真黃金鏈（輸出欄名 `GOLD`） | `data/gold/gold_role_monthly_returns.csv` | 2004-12 起真實 GLD；之前是 proxy（期貨近月、再之前世界銀行月均價）；**不是 CEF**，不含白銀 |
| anti-beta | BTAL long proxy F1 或 S3 → 2011-10 起真實 BTAL | `data/derived/btal_extended_{F1,S3}_monthly_returns.csv` | 2011-10 之前是 proxy，之後是真實 BTAL（鏈接） |
| managed futures（Structural MF sleeve 的 LONG vehicle） | AQR TSMOM（全資產聚合，月報酬） | `data/aqr/tsmom_monthly.csv` | managed-futures **類別 proxy**，不是 DBMF 重建 |

F1 與 S3、Structural MF 的 sleeve／vehicle 區分、月頻訊號的定義，都跟 v1 相同，見 v1 的 README。

## Runtime 規則

Harness 的例行 LONG 路徑**原樣消費**這些凍結序列。不重新擬合 F1、不重建 S3、不重建黃金鏈、不下載、不修補。
`provenance/gold_construction_AUDIT_ONLY/build_gold_role.py` 與 `provenance/proxy_construction_AUDIT_ONLY/build_proxy.py` 只留作 audit；Harness 不 import、不執行它們。
資料要延長或更換＝出新版 kit 並在 `long_history_universe.REGISTERED_KITS` 登記新的 payload identity，不是覆寫這個目錄。

## 驗證

```
python3 verify_kit.py [--expect <REGISTERED_KITS["v2"]>] [--v1 ../lab_kit_long_history_v1]
```

只用標準函式庫。檢查每個檔的 SHA-256、payload identity、BTAL 2011-10 splice、黃金三段（逐月從原始檔重算、2004-12 起等於真實 GLD、無缺月、只含完整月份），給 `--v1` 時另外確認非黃金的資料檔與 v1 逐位元組相同。

## 檔案

| 路徑 | 類別 | 用途 |
|---|---|---|
| `data/tickers/{QQQ_full,VUSTX_full,XLE_full}.csv` | data | v1 複本 |
| `data/aqr/tsmom_monthly.csv` | data | v1 複本 |
| `data/derived/btal_extended_{F1,S3}_monthly_returns.csv`、`btal_proxy_monthly_returns.csv` | data | v1 複本 |
| `data/gold/gold_role_monthly_returns.csv` | data | 黃金角色（Harness 讀這一份） |
| `data/gold/GLD.csv`、`GC_F_daily_close.csv`、`worldbank_gold_monthly_avg.csv` | data | 黃金鏈的三份原始輸入；`GLD.csv` 另用於 splice 檢查 |
| `provenance/input_identity_26Y.json`、`proxy_spec.json`、`slot_weights_frozen.json` | provenance | v1 複本（其中 GLD 一項描述的是 v1 的 CEF，不適用 v2） |
| `provenance/*_AUDIT_ONLY/` | provenance | 建構程式碼，audit only |
| `reference/v2_monthly_returns_frozen.csv` | reference | v2 的 RS_LONG／US_ENGINE × F1／S3 月報酬凍結值，供迴歸測試 |
| `verify_kit.py` | tool | 完整性檢查 |
| `KIT_MANIFEST.json` | — | 身分與 hash |
