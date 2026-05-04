# Binance Crypto Data Pipeline

[简体中文](./README_CN.md) · **English**

A robust, configurable pipeline for downloading and maintaining **Binance USDT-spot 1-minute K-line data**, with automatic aggregation into 5m / 15m / 30m / 1h / 4h / 1d timeframes.

> **No API key required** — uses Binance public market-data endpoints only.

---

## 📋 Table of Contents

- [Features](#features)
- [System Requirements](#system-requirements)
- [Quick Start (5 minutes)](#quick-start-5-minutes)
- [Detailed Workflow](#detailed-workflow)
- [Daily Maintenance](#daily-maintenance)
- [Audit & Verification](#audit--verification)
- [Universe Management](#universe-management)
- [Architecture](#architecture)
- [Script Index](#script-index)
- [Configuration Reference](#configuration-reference)
- [Data Format](#data-format)
- [Design Notes](#design-notes)
- [Troubleshooting](#troubleshooting)
- [License](#license)

---

## Features

- 🔄 **Smart incremental update**: Re-downloads last N months on each run to fix any gaps from past errors (`REBUILD_RECENT_MONTHS=2` by default)
- 🌍 **UTC+8 timezone-aware**: All timestamps stored as naive UTC+8 wall-clock for consistent local-day alignment
- 🛡️ **Atomic writes**: All parquet writes use `tmp → rename` to prevent corruption on interrupt
- 🚦 **Built-in rate limiting**: Reads `X-MBX-USED-WEIGHT-1M` headers, respects 429/418 backoff, never exceeds Binance's 6000 weight/min limit
- 🧵 **Concurrent**: 12-thread download with HTTP Session reuse (3-5x faster than naive)
- 🔍 **Full audit toolkit**: Minute-level continuity check, multi-timeframe consistency check, random-sample CSV export for Excel inspection
- 📊 **6 derived timeframes**: 5m, 15m, 30m, 1h, 4h, 1d (auto-aggregated from raw 1m data)
- 🆕 **Whitelist override**: Force-include specific symbols regardless of all filters

---

## System Requirements

- **Python**: 3.9+ (tested on 3.10)
- **Disk**: ~2-5 GB for 100 symbols × 3 years of 1m data + 6 derived timeframes
- **RAM**: 4 GB+ recommended (12 concurrent threads each loading parquet files)
- **Network**: Direct or proxied access to `api.binance.com` (no API key needed)

---

## Quick Start (5 minutes)

```bash
# 1. Clone the repo
git clone https://github.com/<your-username>/<repo-name>.git
cd <repo-name>

# 2. Install dependencies
pip install -r requirements.txt

# 3. Configure data directory (default: ~/crypto_data)
export CRYPTO_DATA_DIR="$HOME/crypto_data"

# 4. (Optional) If your network can't reach api.binance.com directly
export http_proxy="http://127.0.0.1:7890"   # adjust to your proxy
export https_proxy="http://127.0.0.1:7890"

# 5. Test connectivity
python 01_test_binance_connectivity.py

# 6. Generate universe (which symbols to track)
python 02_rank_usdt_pairs.py        # ~2-5 minutes
python 03_filter_universe.py        # ~1 second

# 7. Cold start: download all history (~30 min - 3 hours, depending on universe)
python 04b_download_crypto_1m.py
python 10_generate_derived_data.py

# 8. Verify data integrity
python 09_deep_audit_crypto.py
python 12_audit_derived_data.py
```

You're done. From now on, just run `./run_daily.sh` daily (or set up a cron) to keep data fresh.

---

## Detailed Workflow

### Step 1: Install dependencies

```bash
pip install -r requirements.txt
```

This installs `pandas`, `numpy`, `requests`, `pyarrow`, `tqdm`, `pytz`, `python-dateutil`. Use a virtualenv or conda env if you prefer isolation:

```bash
conda create -n crypto_data python=3.10 -y
conda activate crypto_data
pip install -r requirements.txt
```

### Step 2: Configure storage location

By default, all parquet files go to `~/crypto_data/`. To override:

```bash
# Option A: temporary (current shell only)
export CRYPTO_DATA_DIR="/mnt/large_disk/crypto_data"

# Option B: persistent (add to ~/.bashrc or ~/.zshrc)
echo 'export CRYPTO_DATA_DIR="/mnt/large_disk/crypto_data"' >> ~/.bashrc

# Option C: copy .env.example to .env, edit, source
cp .env.example .env
nano .env
source .env
```

The directory will be created automatically on first run.

### Step 3: Configure proxy (only if needed)

If your network blocks `api.binance.com`, set HTTP/HTTPS proxy:

```bash
export http_proxy="http://127.0.0.1:7890"
export https_proxy="http://127.0.0.1:7890"
```

Test connectivity:

```bash
python 01_test_binance_connectivity.py
```

You should see Binance return BTCUSDT 1-minute K-lines for a recent date range. If it hangs, your proxy isn't working — fix it before proceeding.

### Step 4: Generate the universe

The "universe" is the list of symbols this pipeline tracks. Generation is two steps:

**4.1 Rank all USDT-spot pairs by trading volume:**

```bash
python 02_rank_usdt_pairs.py
```

This calls `/api/v3/exchangeInfo` to list all USDT pairs, then for each pair fetches daily K-lines for a configurable time window and computes total trading volume. Output: `binance_usdt_rank.csv`.

> **Customize**: Edit `START_DATE` / `END_DATE` at the top of `02_rank_usdt_pairs.py` to set the volume-counting window (default looks at the past few months).

**4.2 Filter to your final universe:**

```bash
python 03_filter_universe.py
```

This applies multiple filters:
1. **MIN_DAYS_COUNT**: Drop coins with too little history (default: 200 days)
2. **LISTED_BEFORE**: Only keep coins listed before a date (default: 2025-01-01) — uses `first_kline_date` field from `02`
3. **TOP_N_LIQUIDITY**: Keep only top N by daily volume (default: 120)
4. **Blacklists**: Stablecoins, fan tokens, GameFi, new memes (4 layers)
5. **Whitelist override**: Force-include specific symbols regardless of filters

Output: `target_universe_final.csv` — this is the master list every other script reads.

> **Customize**: Edit `BLACKLIST_*` and `WHITELIST` lists in `03_filter_universe.py` to your preferences.

### Step 5: Cold-start download

This is a one-time operation to populate full historical 1m data:

```bash
python 04b_download_crypto_1m.py
```

Default downloads from `2023-01-01` to `2026-03-31` (configurable via `START_DATE_FULL` / `END_DATE_FULL`). Each symbol's data is split monthly: `<symbol>/202301.parquet`, `<symbol>/202302.parquet`, etc.

**Expected output:**

```
🚀 [正式模式] 2023-01-01 00:00:00 -> 2026-03-31 23:59:30
🚀 任务开始: 93 个币种 | 线程: 12
📦 [BTCUSDT] 需补 39 个月份: 202301 ~ 202603
  ✅ [BTCUSDT] 1/39 202301 (44640 行)
  ✅ [BTCUSDT] 2/39 202302 (40320 行)
  ...
🎉 完美！全部下载完成。
```

**Time estimate**: ~30 minutes for 100 symbols × 3 years on a fast connection. Network-bound (12 concurrent HTTP requests).

### Step 6: Generate derived timeframes

Aggregate the 1m data into 5m/15m/30m/1h/4h/1d:

```bash
python 10_generate_derived_data.py
```

This is also a one-time cold-start. It reads every 1m parquet, resamples 6 ways, writes to `<DATA_DIR>/{5m,15m,30m,1h,4h,1d}/<symbol>/<YYYYMM>.parquet`.

**Time estimate**: ~5-10 minutes for 100 symbols × 3 years × 6 timeframes.

### Step 7: Verify data integrity

Three audit tools are bundled — run them after cold-start to confirm everything is clean:

```bash
python 09_deep_audit_crypto.py       # 1m minute-level continuity
python 12_audit_derived_data.py      # Derived data 6-timeframe audit
python 99_check_crypto_sample.py     # Random-sample CSV export for Excel
```

Each prints a clear PASS/FAIL summary. See [Audit & Verification](#audit--verification).

---

## Daily Maintenance

After cold-start, daily updates are simple:

```bash
python 08_update_crypto_smart.py     # Update last 2 months of 1m
python 11_update_derived_daily.py    # Update last 2 months of derived
```

Or use the bundled shell script:

```bash
./run_daily.sh
```

`run_daily.sh` writes to `cron_daily.log`. Check the log to see if today's update succeeded:

```bash
tail -50 cron_daily.log
```

### Cron setup (fully automated)

Binance daily K-lines close at UTC 00:00 (= UTC+8 08:00). Schedule the script to run a few seconds after, to ensure data has been published:

```bash
crontab -e
# Add this line:
0 8 * * * sleep 40; cd /path/to/crypto_data_pipeline && ./run_daily.sh
```

### Why "rebuild last 2 months" instead of pure incremental?

Binance occasionally revises recent K-lines (corrects bad data, fills gaps after exchange downtime). By re-downloading the last 2 months on each run with deduplication, the pipeline auto-corrects any prior errors. Cost: ~5 minutes/day. Benefit: rock-solid data integrity.

You can change this with `REBUILD_RECENT_MONTHS` at the top of `08_update_crypto_smart.py` and `11_update_derived_daily.py`. Set both to the same value:

- `0` = pure incremental (fastest, but won't fix any historical issues)
- `1` = rebuild only current month
- `2` = **default** (current + previous month)
- `5` or more = aggressive rebuild (use if you suspect long-term gaps)

---

## Audit & Verification

### `09_deep_audit_crypto.py` — 1m minute-level audit

Verifies that no minute is missing from any 1m parquet. Configure `AUDIT_RECENT_MONTHS`:

- `0` = audit all history
- `2` = **default**, audit last 2 months
- `12` = audit last year

Output: terminal table + `audit_09_report.csv` with per-symbol details.

### `12_audit_derived_data.py` — derived multi-timeframe audit

Same idea, but for the 6 derived timeframes. Outputs a cross-timeframe summary table:

```
  timeframe        PASS   FAIL   跳过   缺K线   最末时间
  5m              93/93     0     0       0    2026-05-04 15:30:00
  15m             93/93     0     0       0    2026-05-04 15:30:00
  ...
  1d              93/93     0     0       0    2026-05-04 00:00:00
  合计           558/558     0     0       0
  🎉 PASS — All 6 timeframes × 93 symbols 100% clean
```

### `99_check_crypto_sample.py` — random-sample CSV export

Picks one random symbol, exports the latest day's data across all 7 timeframes (1m + 6 derived) to `debug_samples/`. Each CSV is small enough to open in Excel for manual inspection.

Also prints OHLCV summary on the console:

```
🎯 Selected: POLUSDT
📅 Audit date: 2026-05-04
tf      Status   Rows         O           H           L           C              V
1m    ✅      932      0.0967      0.0975      0.0950      0.0970     17702481.50
5m    ✅      187      0.0967      0.0975      0.0950      0.0970     17702481.50
...
1d    ✅        1      0.0967      0.0975      0.0950      0.0970     17702481.50
```

> The OHLCV totals should match across timeframes for the same day (because they're all aggregated from the same 1m data). If they differ wildly, something's wrong.

---

## Universe Management

When you want to change which symbols you track (quarterly is reasonable):

```bash
# 1. Re-rank pairs by trading volume (edit START_DATE/END_DATE in 02 if needed)
python 02_rank_usdt_pairs.py

# 2. Edit 03_filter_universe.py: blacklists, whitelists, thresholds
nano 03_filter_universe.py

# 3. Regenerate universe
python 03_filter_universe.py

# 4. Clean up orphan data (interactive: shows you what will be deleted, asks 'yes')
python 04a_cleanup_orphan_symbols.py

# 5. Cold-start any newly-added symbols
python 04b_download_crypto_1m.py    # auto-detects which symbols are missing
python 10_generate_derived_data.py  # regenerate all derived data
```

**Step 4** (`04a`) deletes symbol folders that are no longer in your universe. It always asks for `yes` confirmation and shows a preview of what will be deleted — safe to run.

---

## Architecture

```
                     target_universe_final.csv
                                │
                                │ (defines which symbols to track)
                                ▼
                          ┌─────┴─────┐
                          │           │
                          ▼           ▼
                ┌─────────────┐ ┌─────────────┐
                │  04b cold   │ │  08 daily   │
                │  start full │ │  incremental│
                │  history    │ │  update     │
                └──────┬──────┘ └──────┬──────┘
                       │               │
                       └───────┬───────┘
                               ▼
                ┌──────────────────────────┐
                │ CRYPTO_DATA_DIR/1m/      │
                │   <symbol>/              │
                │     YYYYMM.parquet ...   │
                └──────────────┬───────────┘
                               │
                ┌──────────────┴──────────────┐
                │                             │
                ▼                             ▼
        ┌──────────────┐             ┌──────────────┐
        │  10 cold     │             │  11 daily    │
        │  start full  │             │  incremental │
        │  resample    │             │  resample    │
        └──────┬───────┘             └──────┬───────┘
               │                            │
               └────────┬───────────────────┘
                        ▼
        ┌─────────────────────────────────────────┐
        │ CRYPTO_DATA_DIR/                        │
        │   {5m,15m,30m,1h,4h,1d}/<symbol>/...   │
        └─────────────────────────────────────────┘
                        │
                        ▼
                ┌──────────────────────┐
                │  09/12/99 audit      │
                │  & sample tools      │
                └──────────────────────┘
```

---

## Script Index

| # | Script | Purpose | When to run |
|---|---|---|---|
| 01 | `01_test_binance_connectivity.py` | API connectivity smoke test | Once, after install |
| 02 | `02_rank_usdt_pairs.py` | Rank USDT spot pairs by trading volume | When changing universe |
| 03 | `03_filter_universe.py` | Apply filters/blacklists/whitelists | When changing universe |
| 04a | `04a_cleanup_orphan_symbols.py` | Delete data for symbols no longer in universe | After universe change |
| 04b | `04b_download_crypto_1m.py` | Cold-start full-history 1m downloader | Once, after universe defined |
| 06 | `06_audit_crypto_data.py` | Full-history month-level audit | Monthly check |
| 08 | `08_update_crypto_smart.py` | **Daily** 1m incremental update | Every day |
| 09 | `09_deep_audit_crypto.py` | 1m minute-level continuity audit | Daily / weekly |
| 10 | `10_generate_derived_data.py` | Cold-start full-history derived generator | Once, after 04b |
| 11 | `11_update_derived_daily.py` | **Daily** derived-data incremental update | Every day, after 08 |
| 12 | `12_audit_derived_data.py` | Derived-data multi-timeframe audit | Daily / weekly |
| 99 | `99_check_crypto_sample.py` | Random-sample CSV export + OHLCV summary | Anytime, for spot-checking |

---

## Configuration Reference

Most scripts have a clearly-marked `# Config` section near the top. Key knobs:

| Setting | Default | In Script | Purpose |
|---|---|---|---|
| `CRYPTO_DATA_DIR` (env var) | `~/crypto_data` | All scripts | Where to store parquet files |
| `START_DATE` / `END_DATE` | (varies) | 02 | Volume-counting window |
| `MIN_DAYS_COUNT` | 200 | 03 | Minimum days of history to qualify |
| `LISTED_BEFORE` | "2025-01-01" | 03 | Drop coins listed after this date |
| `TOP_N_LIQUIDITY` | 120 | 03 | Top-N by avg daily volume |
| `BLACKLIST_*` / `WHITELIST` | (curated lists) | 03 | Manual filter overrides |
| `START_DATE_FULL` / `END_DATE_FULL` | "2023-01-01" / "2026-03-31" | 04b | Cold-start time window |
| `MAX_WORKERS` | 8-12 | All download/process scripts | Concurrent threads |
| `WEIGHT_SOFT_LIMIT` | 4500 | 04b, 08 | Rate-limit threshold (Binance allows 6000) |
| `REBUILD_RECENT_MONTHS` | 2 | 08, 11 | Months to re-fetch on each daily run |
| `AUDIT_RECENT_MONTHS` | 2 | 09, 12 | Months to audit (0 = full history) |
| `TARGET_TIMEFRAMES` | `['5m','15m','30m','1h','4h','1d']` | 10, 11 | Which timeframes to generate |

---

## Data Format

Each parquet file contains 10 columns (Snappy-compressed):

| Column | Type | Description |
|---|---|---|
| `open_time` | datetime (naive UTC+8) | K-line start time |
| `open` | float | Open price |
| `high` | float | High price |
| `low` | float | Low price |
| `close` | float | Close price |
| `volume` | float | Base-asset volume |
| `quote_asset_volume` | float | Quote-asset (USDT) volume |
| `number_of_trades` | int | Trade count |
| `taker_buy_base` | float | Taker buy base-asset volume |
| `taker_buy_quote` | float | Taker buy quote-asset volume |

Read in Python:

```python
import pandas as pd
df = pd.read_parquet("path/to/BTCUSDT/202604.parquet")
print(df.head())
```

---

## Design Notes

### Timezone (UTC+8)

All timestamps are stored as **naive `datetime` representing UTC+8 wall-clock time**. This means:
- `open_time = 2026-04-15 08:00:00` represents UTC+8 8 AM (China Standard Time)
- Daily K-lines align to UTC+8 midnight, **not** UTC midnight
- This differs from Binance's official `1d` K-lines (UTC-aligned) by 8 hours

If you want UTC alignment instead, change `'Asia/Shanghai'` to `'UTC'` in scripts 04b/08/etc. (search for `tz_convert`).

### Why CSV-driven instead of folder-driven?

Scripts read symbols from `target_universe_final.csv` rather than scanning the data folder. This makes universe changes explicit and prevents accidental processing of stale data. Combined with `04a_cleanup_orphan_symbols.py`, it gives you full control over what gets tracked.

### Atomic writes

Every parquet write goes through `tmp → rename` (`os.replace`):

```python
df.to_parquet(temp_path, ...)
os.replace(temp_path, final_path)   # atomic on POSIX
```

This means a SIGINT or system crash during a write can leave a `.tmp` file but **never** corrupts the final parquet. Combined with read-validation in 08's `save_and_merge`, the pipeline is interrupt-safe.

### Rate limiting

Binance Spot API: 6000 weight per minute per IP. `/api/v3/klines` weight=2 per request. The pipeline:
- Reads `X-MBX-USED-WEIGHT-1M` response header on every request
- If used weight exceeds `WEIGHT_SOFT_LIMIT` (4500), sleeps 30s
- On HTTP 429: respects `Retry-After` header
- On HTTP 418 (IP banned): sleeps 5-10 minutes, logs error
- Connection pooling via `requests.Session()` per thread (3-5x speedup)

You should never hit Binance's hard limits with these defaults.

---

## Troubleshooting

### "Connection timeout" or "Cannot reach api.binance.com"

Your network blocks Binance. Set up an HTTP proxy:
```bash
export http_proxy="http://127.0.0.1:7890"
export https_proxy="http://127.0.0.1:7890"
```

### "FileNotFoundError: target_universe_final.csv"

Run `02` and `03` first to generate it.

### Audit shows missing minutes

This can happen if:
1. Binance had downtime during that period (rare, but happens — verify by querying their status page)
2. A previous run was interrupted and didn't finish a month

Fix: just re-run `08_update_crypto_smart.py` with `REBUILD_RECENT_MONTHS` covering the affected months. The atomic merge will fill the gap.

### Disk space running out

Each year of 1m data per symbol is ~30-50 MB. For 100 symbols × 3 years = ~10-15 GB. Derived timeframes add ~10-15% more. To save space:
- Reduce universe size (lower `TOP_N_LIQUIDITY` in 03)
- Reduce time range (later `START_DATE_FULL` in 04b)
- Drop timeframes you don't need (edit `TARGET_TIMEFRAMES` in 10/11)

---

## License

MIT — see [LICENSE](./LICENSE) file.

## Disclaimer

This tool fetches public market data only. It is not investment advice and the maintainers take no responsibility for any trading decisions you make based on the data. Always verify data integrity using the audit tools (09, 12, 99) before trusting the data for production use.
