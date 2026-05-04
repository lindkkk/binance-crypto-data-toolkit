import requests
import pandas as pd
import os
import time
import threading
from datetime import datetime, timedelta
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor, as_completed
from pytz import timezone
from requests.adapters import HTTPAdapter

# ================= 配置区 =================

# 1. 调试模式
# True = 只下 5 个币，只下最近 3 个月
# False = 全量下载
IS_TEST_MODE = False

# 2. 并发数
# Binance Spot REQUEST_WEIGHT 上限 6000/min, /klines 单次 = 2 权重
# 12 线程 + Session 复用 + 智能限速, 稳态约 1500-3000 权重/min, 留足缓冲
MAX_WORKERS = 12

# 3. 时间范围 (UTC+8)
START_DATE_FULL = "2023-01-01 00:00:00"
END_DATE_FULL = "2026-03-31 23:59:30"   # 冷启动结束时间, 此后由 08 号增量更新

# 4. 路径配置: 读环境变量 CRYPTO_DATA_DIR, 默认 ~/crypto_data
DATA_ROOT = os.environ.get('CRYPTO_DATA_DIR', os.path.expanduser('~/crypto_data'))
BASE_DIR = os.path.join(DATA_ROOT, '1m')
SYMBOL_LIST_FILE = "target_universe_final.csv"
ERROR_LOG_FILE = "download_error.txt"

# 5. 限速配置 (绝不踩 Binance 红线)
# Binance Spot 实际 REQUEST_WEIGHT 上限 6000/min
WEIGHT_SOFT_LIMIT = 4500        # 软阈值, 上限 6000, 留 1500 缓冲
WEIGHT_BACKOFF_SEC = 30         # 触发软限流时主动休眠秒数
HTTP_429_DEFAULT_BACKOFF = 60   # 429 无 Retry-After 时的退避秒数
HTTP_418_DEFAULT_BACKOFF = 300  # 418 (IP 封禁) 兜底休眠 5 分钟
HTTP_418_MAX_BACKOFF = 600      # 418 最长不超过 10 分钟

# =========================================

# 每个线程独立 Session, 复用 TCP/TLS 连接, 大幅减少握手开销
_thread_local = threading.local()

def get_session():
    """每线程懒加载一个 requests.Session, 配合连接池减少 TLS 握手"""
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

def get_date_range():
    """返回 UTC+8 的起止时间字符串。终点固定 = END_DATE_FULL；起点视模式而定。"""
    end_str = END_DATE_FULL

    if IS_TEST_MODE:
        # 测试：取 END_DATE_FULL 前 90 天
        end_dt = pd.to_datetime(end_str)
        start_dt = end_dt - timedelta(days=90)
        start_str = start_dt.strftime('%Y-%m-%d %H:%M:%S')
        print(f"🧪 [测试模式] {start_str} -> {end_str}")
    else:
        # 正式：2023-01-01
        start_str = START_DATE_FULL
        print(f"🚀 [正式模式] {start_str} -> {end_str}")

    return start_str, end_str

def get_month_ranges(start_str, end_str):
    """生成按月切分的时间段 (UTC Timestamp 毫秒)"""
    # 统一按 Shanghai 时间解析字符串，然后转 UTC 毫秒
    tz = timezone('Asia/Shanghai')
    start_dt = tz.localize(pd.to_datetime(start_str))
    end_dt = tz.localize(pd.to_datetime(end_str))
    
    ranges = []
    current = start_dt.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    
    while current <= end_dt:
        # 下个月1号
        if current.month == 12:
            next_month = current.replace(year=current.year+1, month=1)
        else:
            next_month = current.replace(month=current.month+1)
            
        month_end = next_month - timedelta(milliseconds=1)
        
        # 截断结束时间
        real_end = month_end if month_end < end_dt else end_dt
        real_start = current if current > start_dt else start_dt
        
        # 转 UTC 毫秒
        ts_start = int(real_start.timestamp() * 1000)
        ts_end = int(real_end.timestamp() * 1000)
        
        # 格式化月份名 (e.g., 202301)
        month_name = current.strftime('%Y%m')
        
        ranges.append((month_name, ts_start, ts_end))
        current = next_month
        
    return ranges

def save_to_parquet(df, filepath):
    """原子写入"""
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    temp_path = filepath + ".tmp"
    try:
        # 统一列名 (保留原始精度，不丢弃)
        cols = [
            'open_time', 'open', 'high', 'low', 'close', 'volume',
            'quote_asset_volume', 'number_of_trades', 'taker_buy_base', 'taker_buy_quote'
        ]
        # 确保列存在
        for c in cols:
            if c not in df.columns: df[c] = None
            
        # 压缩存盘
        df[cols].to_parquet(temp_path, compression='snappy')
        os.replace(temp_path, filepath)
    except Exception as e:
        err_msg = f"写入失败 {filepath}: {e}"
        print(err_msg)
        log_error(err_msg)
        if os.path.exists(temp_path): os.remove(temp_path)

def fetch_binance_klines(symbol, start_ts, end_ts):
    """
    下载指定时间段的所有 1m K 线 (自动分页 + 智能限速)。
    严格遵守 Binance 速率规则：
      - 读取 X-MBX-USED-WEIGHT-1M 响应头, 超软阈值主动休眠
      - 429 (速率超限): 尊重 Retry-After
      - 418 (IP 封禁):  长退避, 不暴力重试
    """
    url = "https://api.binance.com/api/v3/klines"
    all_data = []
    current_ts = start_ts
    session = get_session()  # 复用本线程的 HTTP 连接

    while current_ts < end_ts:
        params = {
            "symbol": symbol,
            "interval": "1m",
            "startTime": current_ts,
            "endTime": end_ts,
            "limit": 1000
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
                raise Exception(f"API Error {res.status_code}: {res.text[:200]}")

            # ---- 读取已用权重, 软限流主动休眠 ----
            used_weight = int(res.headers.get('X-MBX-USED-WEIGHT-1M', '0'))
            if used_weight > WEIGHT_SOFT_LIMIT:
                tqdm.write(f"  ⚠️ used_weight={used_weight} 超软阈值 {WEIGHT_SOFT_LIMIT}, 休眠 {WEIGHT_BACKOFF_SEC}s")
                time.sleep(WEIGHT_BACKOFF_SEC)

            data = res.json()
            if not data:
                break

            all_data.extend(data)

            # 更新游标 (最后一条 close_time + 1ms)
            last_close_ts = data[-1][6]
            current_ts = last_close_ts + 1

        except requests.exceptions.RequestException as e:
            # 纯网络错误退避后继续 (不消耗当前重试次数)
            time.sleep(2)
            continue
        except Exception as e:
            raise e  # 抛给上层处理重试

    return all_data

def download_worker(symbol, start_str, end_str):
    """单币种下载工兵 (含双层进度日志)"""
    safe_symbol = symbol.replace('/', '')
    stock_dir = os.path.join(BASE_DIR, safe_symbol)

    month_ranges = get_month_ranges(start_str, end_str)

    # 先过滤出真正需要下载的月份, 用于打印精准进度
    todo = [
        (ms, ts, te) for ms, ts, te in month_ranges
        if not os.path.exists(os.path.join(stock_dir, f"{ms}.parquet"))
    ]

    # 全部已存在, 静默跳过 (避免无用刷屏)
    if not todo:
        return symbol

    tqdm.write(f"📦 [{symbol}] 需补 {len(todo)} 个月份: {todo[0][0]} ~ {todo[-1][0]}")

    for idx, (month_str, ts_start, ts_end) in enumerate(todo, 1):
        file_path = os.path.join(stock_dir, f"{month_str}.parquet")

        # === 重试机制 ===
        success = False
        for attempt in range(5):
            try:
                raw_data = fetch_binance_klines(safe_symbol, ts_start, ts_end)

                if not raw_data:
                    # 该月份无数据 (上市前 / 暂停期), 正常现象
                    tqdm.write(f"  ⏭️  [{symbol}] {idx}/{len(todo)} {month_str} 无数据 (上市前或暂停期)")
                    success = True
                    break

                df = pd.DataFrame(raw_data, columns=[
                    "open_time", "open", "high", "low", "close", "volume",
                    "close_time", "quote_asset_volume", "number_of_trades",
                    "taker_buy_base", "taker_buy_quote", "ignore"
                ])

                # 时间戳转 UTC+8
                df["open_time"] = pd.to_datetime(df["open_time"], unit='ms', utc=True).dt.tz_convert('Asia/Shanghai').dt.tz_localize(None)
                # 类型转换
                float_cols = ['open', 'high', 'low', 'close', 'volume', 'quote_asset_volume']
                for c in float_cols:
                    df[c] = df[c].astype(float)

                save_to_parquet(df, file_path)

                tqdm.write(f"  ✅ [{symbol}] {idx}/{len(todo)} {month_str} ({len(df)} 行)")
                success = True
                break

            except Exception as e:
                tqdm.write(f"  ⚠️  [{symbol}] {month_str} 重试 {attempt+1}/5: {e}")
                time.sleep(2)

        if not success:
            log_error(f"{safe_symbol} {month_str} 失败")
            tqdm.write(f"  ❌ [{symbol}] {month_str} 5 次重试全部失败")

    return symbol

def main():
    # 1. 读取清单
    if not os.path.exists(SYMBOL_LIST_FILE):
        print(f"❌ 未找到清单: {SYMBOL_LIST_FILE}")
        return
    
    if os.path.exists(ERROR_LOG_FILE):
        os.remove(ERROR_LOG_FILE)

    df_list = pd.read_csv(SYMBOL_LIST_FILE)
    all_symbols = df_list['symbol'].tolist()
    
    start_str, end_str = get_date_range()
    
    if IS_TEST_MODE:
        target_symbols = all_symbols[:5] # 前5个通常是 BTC, ETH 等
    else:
        target_symbols = all_symbols

    print(f"🚀 任务开始: {len(target_symbols)} 个币种 | 线程: {MAX_WORKERS}")
    print(f"📂 存储: {BASE_DIR}")
    print("-" * 30)

    # 2. 执行线程池
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(download_worker, s, start_str, end_str): s for s in target_symbols}
        
        pbar = tqdm(total=len(target_symbols), desc="总体进度", unit="个")
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"线程崩溃: {e}")
            finally:
                pbar.update(1)
        pbar.close()

    if os.path.exists(ERROR_LOG_FILE):
        print(f"\n⚠️ 有错误发生，请查看 {ERROR_LOG_FILE}")
    else:
        print("\n🎉 完美！全部下载完成。")

if __name__ == "__main__":
    main()