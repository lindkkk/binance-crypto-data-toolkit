import requests
import pandas as pd
import os
import time
import threading
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor, as_completed
from pytz import timezone
from requests.adapters import HTTPAdapter

# ================= 🔧 灵活配置区 =================

# 1. 动态获取脚本所在目录 (代码和CSV都在这里)
# 这样无论你把项目文件夹放在哪里，只要CSV在脚本旁边，就能找到
CURRENT_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

# 2. 核心配置文件路径
SYMBOL_LIST_FILE = os.path.join(CURRENT_SCRIPT_DIR, "target_universe_final.csv")
ERROR_LOG_FILE = os.path.join(CURRENT_SCRIPT_DIR, "smart_update_error.txt")

# 3. 数据存储目录: 读环境变量 CRYPTO_DATA_DIR, 默认 ~/crypto_data
# 推荐指向大容量硬盘 (export CRYPTO_DATA_DIR=/mnt/big_disk/crypto_data)
DATA_STORAGE_ROOT = os.environ.get('CRYPTO_DATA_DIR', os.path.expanduser('~/crypto_data'))
BASE_DIR = os.path.join(DATA_STORAGE_ROOT, "1m")

MAX_WORKERS = 12

# 强制重下最近 N 个月 (核心数据健壮性配置)
# 0  = 纯增量 (从 last_dt+1min 起, 不修复历史漏分钟)
# 1  = 重下当前月
# 2  = 重下当前月 + 上月  ← 推荐, 兼顾健壮性与流量
# 5  = 重下最近 5 个月    (流量更大, 更稳)
# 12 = 重下过去一整年    (慎用, 流量很大)
# 注意: 任何 >= 1 的值, 配合 save_and_merge 的去重逻辑, 都能修复中间漏分钟和 Binance 数据修订;
#       且老于 N 个月的历史月份永不被触碰, 保持安全.
REBUILD_RECENT_MONTHS = 2

# 限速配置 (与 04b 对齐, 绝不踩 Binance 红线)
WEIGHT_SOFT_LIMIT = 4500          # Spot 上限 6000, 留 1500 缓冲
WEIGHT_BACKOFF_SEC = 30
HTTP_429_DEFAULT_BACKOFF = 60
HTTP_418_DEFAULT_BACKOFF = 300
HTTP_418_MAX_BACKOFF = 600
# =================================================

# 每线程独立 Session, 复用 TCP/TLS, 减少握手开销 (3-5x 加速)
_thread_local = threading.local()

def get_session():
    if not hasattr(_thread_local, 'session'):
        s = requests.Session()
        adapter = HTTPAdapter(pool_connections=20, pool_maxsize=20)
        s.mount('http://', adapter)
        s.mount('https://', adapter)
        _thread_local.session = s
    return _thread_local.session

def log_error(msg):
    timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    with open(ERROR_LOG_FILE, "a") as f:
        f.write(f"[{timestamp}] {msg}\n")

def get_last_timestamp(symbol):
    """读取最后一条数据的时间"""
    safe_symbol = symbol.replace('/', '')
    dir_path = os.path.join(BASE_DIR, safe_symbol)
    
    if not os.path.exists(dir_path):
        return symbol, None, "❌ 无目录"
    
    files = sorted([f for f in os.listdir(dir_path) if f.endswith(".parquet")])
    if not files:
        return symbol, None, "⚠️ 空目录"
    
    last_file = os.path.join(dir_path, files[-1])
    try:
        df = pd.read_parquet(last_file, columns=['open_time'])
        if df.empty: return symbol, None, "⚠️ 文件为空"
        last_dt = df['open_time'].iloc[-1]
        last_dt = pd.to_datetime(last_dt).to_pydatetime()
        return symbol, last_dt, "OK"
    except Exception as e:
        return symbol, None, f"❌ 读取错: {e}"

def fetch_binance_klines(symbol, start_ts, end_ts):
    """
    增量下载: start_ts → end_ts (or now-3min)
    含: Session 复用 / 权重监控 / 429&418 智能退避 / 连续错误熔断
    """
    url = "https://api.binance.com/api/v3/klines"
    all_data = []
    current_ts = start_ts
    session = get_session()

    # 连续错误计数上限, 防止永久错误导致死循环
    consecutive_errors = 0
    MAX_CONSECUTIVE_ERRORS = 10

    while current_ts < end_ts:
        # 预留 3 分钟缓冲, 防止 K 线未生成
        if current_ts > (int(time.time() * 1000) - 3 * 60 * 1000):
            break

        params = {
            "symbol": symbol, "interval": "1m",
            "startTime": current_ts, "endTime": end_ts, "limit": 1000
        }
        try:
            res = session.get(url, params=params, timeout=10)

            # ---- 处理硬限流 ----
            if res.status_code == 418:
                retry_after = int(res.headers.get('Retry-After', HTTP_418_DEFAULT_BACKOFF))
                sleep_sec = min(max(retry_after, HTTP_418_DEFAULT_BACKOFF), HTTP_418_MAX_BACKOFF)
                log_error(f"{symbol} HTTP 418 IP banned, sleeping {sleep_sec}s")
                time.sleep(sleep_sec)
                continue

            if res.status_code == 429:
                retry_after = int(res.headers.get('Retry-After', HTTP_429_DEFAULT_BACKOFF))
                time.sleep(retry_after + 1)
                continue

            if res.status_code != 200:
                consecutive_errors += 1
                if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                    raise Exception(f"连续 {MAX_CONSECUTIVE_ERRORS} 次 HTTP {res.status_code}: {res.text[:120]}")
                time.sleep(1)
                continue

            # ---- 软限流: 主动监控权重 ----
            used_weight = int(res.headers.get('X-MBX-USED-WEIGHT-1M', '0'))
            if used_weight > WEIGHT_SOFT_LIMIT:
                tqdm.write(f"  ⚠️  used_weight={used_weight} 超软阈值 {WEIGHT_SOFT_LIMIT}, 休眠 {WEIGHT_BACKOFF_SEC}s")
                time.sleep(WEIGHT_BACKOFF_SEC)

            consecutive_errors = 0
            data = res.json()
            if not data:
                break
            all_data.extend(data)
            current_ts = data[-1][6] + 1

        except requests.exceptions.RequestException as e:
            consecutive_errors += 1
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                raise Exception(f"连续 {MAX_CONSECUTIVE_ERRORS} 次网络错误: {e}")
            time.sleep(1)

    return all_data

def save_and_merge(symbol, df_new, month_str):
    safe_symbol = symbol.replace('/', '')
    dir_path = os.path.join(BASE_DIR, safe_symbol)
    os.makedirs(dir_path, exist_ok=True)
    file_path = os.path.join(dir_path, f"{month_str}.parquet")
    temp_path = file_path + ".tmp"
    
    try:
        cols = ['open_time', 'open', 'high', 'low', 'close', 'volume',
                'quote_asset_volume', 'number_of_trades', 'taker_buy_base', 'taker_buy_quote']
        for c in cols:
            if c not in df_new.columns: df_new[c] = None
        final_df = df_new[cols]

        if os.path.exists(file_path):
            try:
                old_df = pd.read_parquet(file_path)
                combined = pd.concat([old_df, final_df])
                final_df = combined.drop_duplicates(subset=['open_time'], keep='last').sort_values('open_time')
            except Exception as e:
                # 修复 #2: 旧文件存在但读不出 → 绝不能用纯增量数据覆盖!
                # 否则历史会全部丢光. 跳过本次写入, 等下次 08 号再尝试
                # (可能是临时锁/正在被其它进程写/磁盘瞬时抖动)
                log_error(f"{symbol} {month_str} 旧文件读取失败, 跳过写入以保护历史: {e}")
                return

        final_df.to_parquet(temp_path, compression='snappy')
        os.replace(temp_path, file_path)
    except Exception as e:
        log_error(f"{symbol} 写入失败: {e}")
        if os.path.exists(temp_path): os.remove(temp_path)

def update_worker(symbol, last_dt, global_target_ts):
    try:
        # 项目时区基准: 所有 naive datetime 都按 UTC+8 解释
        tz = timezone('Asia/Shanghai')

        if last_dt is None:
            # 新币: 从 2023-01-01 00:00 (UTC+8) 全量下载
            start_dt = tz.localize(datetime(2023, 1, 1))
            start_ts = int(start_dt.timestamp() * 1000)
            tqdm.write(f"📦 [{symbol}] 新币, 全量下载 (2023-01-01 → 现在)")
        else:
            # 修复时区漂移: last_dt 是 UTC+8 wall clock 的 naive datetime,
            # 必须显式 localize, 否则 .timestamp() 会按系统本地时区解释
            last_dt_aware = tz.localize(last_dt)
            incremental_ts = int(last_dt_aware.timestamp() * 1000) + 60000

            if REBUILD_RECENT_MONTHS > 0:
                # 强制重下最近 N 个月: 起点 = 当前月 1 号 - (N-1) 个月
                now_local = datetime.now(tz)
                this_month_first = now_local.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
                target_first = this_month_first - relativedelta(months=REBUILD_RECENT_MONTHS - 1)
                rebuild_ts = int(target_first.timestamp() * 1000)

                # 取 rebuild_ts 与 incremental_ts 的较早者, 防止数据出现长断档
                start_ts = min(rebuild_ts, incremental_ts)

                if start_ts == rebuild_ts:
                    target_str = target_first.strftime('%Y-%m-%d')
                    tqdm.write(f"📦 [{symbol}] 重下最近 {REBUILD_RECENT_MONTHS} 月 (从 {target_str} 起)")
                else:
                    # last_dt 早于 rebuild 起点 -> 检测到长断档, 全量 catch-up
                    catchup_str = last_dt_aware.strftime('%Y-%m-%d %H:%M')
                    tqdm.write(f"📦 [{symbol}] 检测到长断档, 补齐 (从 {catchup_str} 续)")
            else:
                # 纯增量模式
                start_ts = incremental_ts
                start_str = last_dt_aware.strftime('%Y-%m-%d %H:%M')
                tqdm.write(f"📦 [{symbol}] 增量更新 (从 {start_str} 续)")

        if start_ts >= global_target_ts:
            return f"{symbol} 无需更新"

        raw_data = fetch_binance_klines(symbol, start_ts, global_target_ts)
        if not raw_data:
            return f"{symbol} 无新数据"

        df = pd.DataFrame(raw_data, columns=[
            "open_time", "open", "high", "low", "close", "volume",
            "close_time", "quote_asset_volume", "number_of_trades",
            "taker_buy_base", "taker_buy_quote", "ignore"
        ])

        df["open_time"] = pd.to_datetime(df["open_time"], unit='ms', utc=True).dt.tz_convert('Asia/Shanghai').dt.tz_localize(None)
        float_cols = ['open', 'high', 'low', 'close', 'volume', 'quote_asset_volume']
        for c in float_cols: df[c] = df[c].astype(float)

        df['month_str'] = df['open_time'].dt.strftime('%Y%m')
        groups = list(df.groupby('month_str'))
        for idx, (month, group) in enumerate(groups, 1):
            save_and_merge(symbol, group, month)
            tqdm.write(f"  ✅ [{symbol}] {idx}/{len(groups)} {month} ({len(group)} 条)")

        return f"{symbol} +{len(df)}条"

    except Exception as e:
        # 修复 #5 配套: 任何异常 (含 fetch 重试上限放弃) 都记日志, 优雅返回, 不让线程崩
        log_error(f"{symbol} update_worker 失败: {e}")
        return f"{symbol} ❌ 失败 ({e})"

def main():
    if os.path.exists(ERROR_LOG_FILE): os.remove(ERROR_LOG_FILE)
    
    print(f"📂 正在读取清单文件: {SYMBOL_LIST_FILE}")
    print(f"💾 数据存储位置: {BASE_DIR}")
    
    if not os.path.exists(SYMBOL_LIST_FILE):
        print(f"❌ 严重错误：依然找不到清单文件！请检查文件是否存在于: {SYMBOL_LIST_FILE}")
        return

    df_list = pd.read_csv(SYMBOL_LIST_FILE)
    all_symbols = df_list['symbol'].tolist()
    
    global_target_ts = int(time.time() * 1000)
    
    print("="*40)
    print(f"🕵️‍♂️ 全员体检 & 自动对齐")
    print(f"🎯 统一目标时间戳: {global_target_ts}")
    print(f"📋 币种数量: {len(all_symbols)}")
    print("="*40)
    
    latest_dates = {}
    new_coins = set()      # 修复 #4: 合法的新币 (无目录), 应当全量下载
    read_errors = set()    # 修复 #4: 读取异常 (parquet 损坏等), 本次跳过, 绝不全量重下

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(get_last_timestamp, s): s for s in all_symbols}
        for future in tqdm(as_completed(futures), total=len(all_symbols), desc="检查进度"):
            sym, dt, msg = future.result()
            if dt:
                latest_dates[sym] = dt
            elif "无目录" in msg or "空目录" in msg:
                new_coins.add(sym)   # 合法新币 (universe 刚加进来)
            else:
                # "❌ 读取错: ..." 或 "⚠️ 文件为空" 等异常状态
                read_errors.add(sym)
                log_error(f"{sym} 读取最新时间失败 ({msg}), 本次跳过以防误触发全量重下")

    # 排除读取错误的币
    target_symbols = [s for s in all_symbols if s not in read_errors]

    if read_errors:
        print(f"\n⚠️  跳过 {len(read_errors)} 个读取异常的币: {sorted(read_errors)}")
        print(f"    详见 {ERROR_LOG_FILE}")
    if new_coins:
        print(f"🆕 发现 {len(new_coins)} 个新币 (将从 2023-01-01 全量下载): {sorted(new_coins)}")

    unique_dates = sorted(list(set(latest_dates.values())))
    if len(unique_dates) > 1:
        print(f"\n⚠️ 发现 {len(unique_dates)} 种不同进度，系统将自动对齐...")
    else:
        print("\n✅ 当前进度完全一致，准备并排前进。")

    print(f"\n🚀 开始下载 {len(target_symbols)} 个币...")
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(update_worker, s, latest_dates.get(s), global_target_ts): s
            for s in target_symbols
        }
        
        pbar = tqdm(total=len(target_symbols), desc="同步中")
        for future in as_completed(futures):
            try:
                res = future.result()
                # 修复 #1: 用关键字识别消息类型, 不再无效匹配 "更新 +"
                if "+" in res and "条" in res:
                    tqdm.write(f"  ✅ {res}")
                elif "❌" in res or "失败" in res or "跳过" in res:
                    tqdm.write(f"  ⚠️  {res}")
            except Exception as e:
                print(f"❌ 异常: {e}")
            finally:
                pbar.update(1)
        pbar.close()

    print("\n🎉 所有任务完成！")

if __name__ == "__main__":
    main()