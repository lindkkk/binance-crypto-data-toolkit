# Binance 加密货币数据流水线

**简体中文** · [English](./README.md)

一套用于下载和维护 **Binance USDT 现货 1 分钟 K 线数据** 的健壮、可配置的流水线，自动聚合成 5m / 15m / 30m / 1h / 4h / 1d 共 6 种衍生时间框架。

> **不需要 API key** —— 仅使用 Binance 公开行情接口。

---

## 📋 目录

- [核心特性](#核心特性)
- [系统要求](#系统要求)
- [快速上手 (5 分钟)](#快速上手-5-分钟)
- [详细使用流程](#详细使用流程)
- [日常维护](#日常维护)
- [审计与验证](#审计与验证)
- [Universe 管理](#universe-管理)
- [架构图](#架构图)
- [脚本索引](#脚本索引)
- [配置参考](#配置参考)
- [数据格式](#数据格式)
- [设计要点](#设计要点)
- [常见问题](#常见问题)
- [许可证](#许可证)

---

## 核心特性

- 🔄 **智能增量更新**：每次运行重下最近 N 个月，自动修复历史漏分钟（默认 `REBUILD_RECENT_MONTHS=2`）
- 🌍 **UTC+8 时区**：所有时间戳以 UTC+8 wall-clock 存储，与中国本地自然日对齐
- 🛡️ **原子写入**：所有 parquet 写入用 `tmp → rename`，中断绝不损坏文件
- 🚦 **智能限速**：读取 `X-MBX-USED-WEIGHT-1M` 头，处理 429/418 退避，绝不超过 Binance 的 6000 权重/分钟限制
- 🧵 **并发下载**：12 线程 + HTTP Session 复用，比朴素实现快 3-5 倍
- 🔍 **完整审计工具**：分钟级连续性检查、跨周期一致性检查、随机抽检导出 CSV
- 📊 **6 种衍生时间框架**：5m/15m/30m/1h/4h/1d，从 1m 自动聚合
- 🆕 **白名单覆盖**：可强制纳入特定币种，绕过所有筛选条件

---

## 系统要求

- **Python**: 3.9+ (在 3.10 上测试通过)
- **磁盘**: 100 个币 × 3 年 1m 数据 + 6 个衍生周期 ≈ 2-5 GB
- **内存**: 推荐 4 GB+ (12 个线程并发读 parquet)
- **网络**: 能访问 `api.binance.com` (无需 API key, 国内一般需要代理)

---

## 快速上手 (5 分钟)

```bash
# 1. 克隆仓库
git clone https://github.com/<你的-用户名>/<仓库名>.git
cd <仓库名>

# 2. 安装依赖
pip install -r requirements.txt

# 3. 配置数据存储目录 (默认 ~/crypto_data)
export CRYPTO_DATA_DIR="$HOME/crypto_data"

# 4. (可选) 国内通常需要代理
export http_proxy="http://127.0.0.1:7890"     # 改成你自己的代理端口
export https_proxy="http://127.0.0.1:7890"

# 5. 测试连通性
python 01_test_binance_connectivity.py

# 6. 生成 universe (要追踪的币种清单)
python 02_rank_usdt_pairs.py        # 拉成交额排名, ~2-5 分钟
python 03_filter_universe.py        # 应用筛选规则, ~1 秒

# 7. 冷启动: 下载全部历史 (~30 分钟到 3 小时)
python 04b_download_crypto_1m.py
python 10_generate_derived_data.py

# 8. 验证数据完整性
python 09_deep_audit_crypto.py
python 12_audit_derived_data.py
```

完成! 之后每天跑 `./run_daily.sh` 即可保持数据最新。

---

## 详细使用流程

### 步骤 1: 安装依赖

```bash
pip install -r requirements.txt
```

会安装 `pandas / numpy / requests / pyarrow / tqdm / pytz / python-dateutil`。推荐用 conda 创建独立环境:

```bash
conda create -n crypto_data python=3.10 -y
conda activate crypto_data
pip install -r requirements.txt
```

### 步骤 2: 配置存储位置

默认所有 parquet 都存到 `~/crypto_data/`。要换位置:

```bash
# 方式 A: 临时 (仅当前 shell)
export CRYPTO_DATA_DIR="/mnt/large_disk/crypto_data"

# 方式 B: 永久 (写入 ~/.bashrc 或 ~/.zshrc)
echo 'export CRYPTO_DATA_DIR="/mnt/large_disk/crypto_data"' >> ~/.bashrc

# 方式 C: 复制 .env.example 为 .env, 编辑后 source
cp .env.example .env
nano .env
source .env
```

目录会在首次运行时自动创建。

### 步骤 3: 配置代理 (国内用户通常需要)

如果你的网络无法直连 `api.binance.com`:

```bash
export http_proxy="http://127.0.0.1:7890"
export https_proxy="http://127.0.0.1:7890"
```

测试连通:

```bash
python 01_test_binance_connectivity.py
```

应该能看到 BTCUSDT 最近一段时间的 1m K 线。如果卡住, 先检查代理是否能用 (`curl https://api.binance.com/api/v3/ping`)。

### 步骤 4: 生成 universe

"Universe" 是这条流水线追踪的币种清单。两步生成:

**4.1 拉所有 USDT 现货对的成交额:**

```bash
python 02_rank_usdt_pairs.py
```

调用 `/api/v3/exchangeInfo` 列出所有 USDT 对, 然后对每个币种拉日线计算总成交额。输出 `binance_usdt_rank.csv`。

> **自定义**: 编辑 `02_rank_usdt_pairs.py` 顶部的 `START_DATE` / `END_DATE` 调整成交额观察窗口。

**4.2 筛选最终 universe:**

```bash
python 03_filter_universe.py
```

应用多重筛选:
1. **MIN_DAYS_COUNT**: 历史数据天数门槛 (默认 200 天)
2. **LISTED_BEFORE**: 仅保留指定日期前上市的币 (默认 2025-01-01) — 用 02 号生成的 `first_kline_date` 字段
3. **TOP_N_LIQUIDITY**: 按日均成交额取前 N (默认 120)
4. **黑名单**: 4 层 (稳定币 / 粉丝币 / GameFi / 新 Meme)
5. **白名单覆盖**: 强制纳入特定币种, 绕过所有筛选

输出 `target_universe_final.csv` —— 后续所有脚本读这份清单。

> **自定义**: 编辑 `03_filter_universe.py` 里的 `BLACKLIST_*` 和 `WHITELIST` 列表。

### 步骤 5: 冷启动下载

一次性操作, 把全部历史 1m 数据拉下来:

```bash
python 04b_download_crypto_1m.py
```

默认 `2023-01-01` ~ `2026-03-31` (顶部 `START_DATE_FULL` / `END_DATE_FULL` 可改)。每个币按月分文件: `<symbol>/202301.parquet`、`<symbol>/202302.parquet` …

**预期输出:**

```
🚀 [正式模式] 2023-01-01 00:00:00 -> 2026-03-31 23:59:30
🚀 任务开始: 93 个币种 | 线程: 12
📦 [BTCUSDT] 需补 39 个月份: 202301 ~ 202603
  ✅ [BTCUSDT] 1/39 202301 (44640 行)
  ✅ [BTCUSDT] 2/39 202302 (40320 行)
  ...
🎉 完美！全部下载完成。
```

**耗时估算**: 100 个币 × 3 年, 网速好的话约 30 分钟。瓶颈在网络 (12 个并发 HTTP 请求)。

### 步骤 6: 生成衍生时间框架

把 1m 聚合成 5m/15m/30m/1h/4h/1d:

```bash
python 10_generate_derived_data.py
```

也是一次性操作。读取每个 1m parquet, 6 路重采样, 写到 `<DATA_DIR>/{5m,15m,30m,1h,4h,1d}/<symbol>/<YYYYMM>.parquet`。

**耗时估算**: 100 个币 × 3 年 × 6 个 timeframe ≈ 5-10 分钟。

### 步骤 7: 验证数据完整性

附带 3 个审计工具, 冷启动后跑一遍确认数据健康:

```bash
python 09_deep_audit_crypto.py       # 1m 分钟级连续性
python 12_audit_derived_data.py      # 衍生数据 6 周期审计
python 99_check_crypto_sample.py     # 随机抽检导出 CSV
```

每个都会输出清晰的 PASS/FAIL 总结。详见 [审计与验证](#审计与验证)。

---

## 日常维护

冷启动完成后, 日常更新只要两条命令:

```bash
python 08_update_crypto_smart.py     # 更新最近 2 个月 1m
python 11_update_derived_daily.py    # 更新最近 2 个月衍生数据
```

或者用打包好的 shell 脚本:

```bash
./run_daily.sh
```

`run_daily.sh` 会写日志到 `cron_daily.log`, 检查日志看今天是否成功:

```bash
tail -50 cron_daily.log
```

### 配置 cron (全自动)

Binance 日线 UTC 00:00 收盘 (= 北京时间 08:00)。建议 cron 在 08:00 后几十秒触发:

```bash
crontab -e
# 添加这一行:
0 8 * * * sleep 40; cd /path/to/crypto_data_pipeline && ./run_daily.sh
```

### 为什么是"重下最近 2 个月"而不是纯增量?

Binance 偶尔会修订最近 K 线 (修复错误数据、填补交易所宕机后的空缺)。每次重下最近 2 个月配合去重写入, 流水线就能自动修正之前的错误。代价: ~5 分钟/天, 收益: 数据稳如泰山。

可在 `08_update_crypto_smart.py` 和 `11_update_derived_daily.py` 顶部修改 `REBUILD_RECENT_MONTHS` (两边设成相同值):

- `0` = 纯增量 (最快, 但不修复历史问题)
- `1` = 仅重下当月
- `2` = **默认** (当月 + 上月)
- `5` 或更多 = 激进重下 (怀疑长期有缺失时用)

---

## 审计与验证

### `09_deep_audit_crypto.py` — 1m 分钟级审计

验证 1m parquet 没有缺分钟。`AUDIT_RECENT_MONTHS` 配置:

- `0` = 全历史
- `2` = **默认**, 最近 2 个月
- `12` = 最近一年

输出: 终端表格 + `audit_09_report.csv` 详细报告。

### `12_audit_derived_data.py` — 衍生多周期审计

类似 09, 但针对 6 种衍生 timeframe。输出跨 timeframe 总结表:

```
  timeframe        PASS   FAIL   跳过   缺K线   最末时间
  5m              93/93     0     0       0    2026-05-04 15:30:00
  15m             93/93     0     0       0    2026-05-04 15:30:00
  ...
  1d              93/93     0     0       0    2026-05-04 00:00:00
  合计           558/558     0     0       0
  🎉 PASS — 全部 6 个 timeframe × 93 个币 100% 合格
```

### `99_check_crypto_sample.py` — 随机抽检 + CSV 导出

随机选 1 个币, 把最新一天的数据 (7 个 timeframe) 导出到 `debug_samples/`, 每个 CSV 都很小, 适合用 Excel 逐根 K 线人工核对。

同时在命令行打印 OHLCV 摘要表:

```
🎯 选中目标: POLUSDT
📅 锁定抽检日期: 2026-05-04
tf      状态      行数         O           H           L           C              V
1m    ✅      932      0.0967      0.0975      0.0950      0.0970     17702481.50
5m    ✅      187      0.0967      0.0975      0.0950      0.0970     17702481.50
...
1d    ✅        1      0.0967      0.0975      0.0950      0.0970     17702481.50
```

> 同一天 7 个 timeframe 的 OHLCV 总值理论上应该一致 (因为都是从同一份 1m 聚合)。差异巨大说明数据有问题。

---

## Universe 管理

想换追踪标的时 (建议每季度做一次):

```bash
# 1. 重拉成交额排名 (改 02 顶部的 START_DATE/END_DATE)
python 02_rank_usdt_pairs.py

# 2. 编辑 03 的黑白名单和阈值
nano 03_filter_universe.py

# 3. 重新生成 universe
python 03_filter_universe.py

# 4. 清理孤立数据 (交互式: 显示要删的, 输 'yes' 才删)
python 04a_cleanup_orphan_symbols.py

# 5. 冷启动新加的币种
python 04b_download_crypto_1m.py    # 自动检测哪些币没下过
python 10_generate_derived_data.py  # 重算所有衍生数据
```

**第 4 步** (`04a`) 会删除 universe 之外的币种数据。它**永远要求输入 yes 二次确认**, 并先列出要删的内容, 用着放心。

---

## 架构图

```
                     target_universe_final.csv
                                │
                                │ (定义追踪哪些币)
                                ▼
                          ┌─────┴─────┐
                          │           │
                          ▼           ▼
                ┌─────────────┐ ┌─────────────┐
                │  04b 冷启动 │ │  08 日常    │
                │  全历史下载 │ │  增量更新   │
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
        │  10 冷启动   │             │  11 日常     │
        │  全量重采样  │             │  增量重采样  │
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
                │  09/12/99 审计 +     │
                │  抽检工具            │
                └──────────────────────┘
```

---

## 脚本索引

| # | 脚本 | 作用 | 何时运行 |
|---|---|---|---|
| 01 | `01_test_binance_connectivity.py` | API 连通性测试 | 安装后跑一次 |
| 02 | `02_rank_usdt_pairs.py` | 按成交额给 USDT 现货对排名 | 换 universe 时 |
| 03 | `03_filter_universe.py` | 应用黑白名单和阈值筛选 | 换 universe 时 |
| 04a | `04a_cleanup_orphan_symbols.py` | 删除不在 universe 的币种数据 | 换 universe 后 |
| 04b | `04b_download_crypto_1m.py` | 冷启动全历史 1m 下载 | universe 定后跑一次 |
| 06 | `06_audit_crypto_data.py` | 全历史月份级审计 | 每月体检 |
| 08 | `08_update_crypto_smart.py` | **每日** 1m 增量更新 | 每天 |
| 09 | `09_deep_audit_crypto.py` | 1m 分钟级连续性审计 | 每天/每周 |
| 10 | `10_generate_derived_data.py` | 冷启动全历史衍生数据 | 04b 后跑一次 |
| 11 | `11_update_derived_daily.py` | **每日** 衍生数据增量更新 | 每天, 在 08 之后 |
| 12 | `12_audit_derived_data.py` | 衍生数据多周期审计 | 每天/每周 |
| 99 | `99_check_crypto_sample.py` | 随机抽检 + OHLCV 摘要 | 任何时候人工核对 |

---

## 配置参考

每个脚本顶部都有清晰的 `# 配置区` 区块。关键参数:

| 参数 | 默认值 | 在哪个脚本 | 作用 |
|---|---|---|---|
| `CRYPTO_DATA_DIR` (环境变量) | `~/crypto_data` | 所有脚本 | parquet 存储位置 |
| `START_DATE` / `END_DATE` | (会变) | 02 | 成交额观察窗口 |
| `MIN_DAYS_COUNT` | 200 | 03 | 历史数据天数门槛 |
| `LISTED_BEFORE` | "2025-01-01" | 03 | 上市时间门槛 |
| `TOP_N_LIQUIDITY` | 120 | 03 | 按日均成交额取前 N |
| `BLACKLIST_*` / `WHITELIST` | (整理过的列表) | 03 | 手工筛选 |
| `START_DATE_FULL` / `END_DATE_FULL` | "2023-01-01" / "2026-03-31" | 04b | 冷启动时间窗口 |
| `MAX_WORKERS` | 8-12 | 所有下载/处理脚本 | 并发线程数 |
| `WEIGHT_SOFT_LIMIT` | 4500 | 04b, 08 | 限速阈值 (Binance 上限 6000) |
| `REBUILD_RECENT_MONTHS` | 2 | 08, 11 | 每次日常运行重下/重算多少月 |
| `AUDIT_RECENT_MONTHS` | 2 | 09, 12 | 审计多少月 (0 = 全历史) |
| `TARGET_TIMEFRAMES` | `['5m','15m','30m','1h','4h','1d']` | 10, 11 | 生成哪些 timeframe |

---

## 数据格式

每个 parquet 文件 10 列 (Snappy 压缩):

| 列名 | 类型 | 说明 |
|---|---|---|
| `open_time` | datetime (UTC+8 naive) | K 线开始时间 |
| `open` | float | 开盘价 |
| `high` | float | 最高价 |
| `low` | float | 最低价 |
| `close` | float | 收盘价 |
| `volume` | float | 标的资产成交量 |
| `quote_asset_volume` | float | USDT 计价成交额 |
| `number_of_trades` | int | 成交笔数 |
| `taker_buy_base` | float | Taker 买入标的资产成交量 |
| `taker_buy_quote` | float | Taker 买入 USDT 计价成交额 |

Python 中读取:

```python
import pandas as pd
df = pd.read_parquet("path/to/BTCUSDT/202604.parquet")
print(df.head())
```

---

## 设计要点

### 时区 (UTC+8)

所有时间戳以 **naive `datetime` 代表 UTC+8 wall-clock 时间** 存储:
- `open_time = 2026-04-15 08:00:00` 代表北京时间早上 8 点
- 日 K 线对齐 UTC+8 午夜, **不是** UTC 午夜
- 这与 Binance 官方 1d K 线 (UTC 对齐) 相差 8 小时

如果你想要 UTC 对齐, 在 04b/08/etc 里把 `'Asia/Shanghai'` 改成 `'UTC'` (搜 `tz_convert`)。

### 为什么是 CSV 驱动而不是文件夹驱动?

脚本从 `target_universe_final.csv` 读币种, 而不是扫数据目录。这让 universe 的变更显式化, 避免误处理过期数据。配合 `04a_cleanup_orphan_symbols.py`, 你对追踪什么币有完全控制权。

### 原子写入

每次 parquet 写入都走 `tmp → rename` (`os.replace`):

```python
df.to_parquet(temp_path, ...)
os.replace(temp_path, final_path)   # POSIX 上原子操作
```

意味着 SIGINT 或系统崩溃可能留下 `.tmp` 文件, 但**绝不会**损坏正式 parquet。配合 08 号 `save_and_merge` 里的读校验, 流水线对中断完全安全。

### 限速

Binance 现货 API: 每 IP 每分钟 6000 权重。`/api/v3/klines` 单次 = 2 权重。流水线:
- 每次请求读 `X-MBX-USED-WEIGHT-1M` 响应头
- 已用权重超过 `WEIGHT_SOFT_LIMIT` (4500) 主动休眠 30s
- HTTP 429: 尊重 `Retry-After` 头
- HTTP 418 (IP 被封): 休眠 5-10 分钟, 写入错误日志
- 每个线程独立 `requests.Session()` 复用连接 (3-5 倍加速)

按默认配置, 永远不会撞 Binance 的硬限制。

---

## 常见问题

### "Connection timeout" 或连不上 api.binance.com

国内网络通常需要代理:
```bash
export http_proxy="http://127.0.0.1:7890"
export https_proxy="http://127.0.0.1:7890"
```

### "FileNotFoundError: target_universe_final.csv"

先跑 `02` 和 `03` 生成。

### 审计报告里有缺分钟

可能原因:
1. Binance 在那段时间宕机过 (罕见, 但确实发生过 — 去他们的状态页面查)
2. 之前某次运行被中断, 没下完一个月

修复: 重新跑 `08_update_crypto_smart.py`, 把 `REBUILD_RECENT_MONTHS` 设大覆盖到那个月。原子合并会自动填补。

### 磁盘空间不够

每年 1m 数据每个币 ~30-50 MB。100 个币 × 3 年 ≈ 10-15 GB。衍生 timeframe 再加 10-15%。要省空间:
- 缩小 universe (调小 03 的 `TOP_N_LIQUIDITY`)
- 缩短时间范围 (调晚 04b 的 `START_DATE_FULL`)
- 删不需要的 timeframe (改 10/11 的 `TARGET_TIMEFRAMES`)

---

## 许可证

MIT — 见 [LICENSE](./LICENSE) 文件。

## 免责声明

本工具仅获取公开行情数据。**不构成投资建议**, 维护者对你基于这份数据做的任何交易决策不负任何责任。生产使用前请务必用审计工具 (09/12/99) 验证数据完整性。
