import requests
import pandas as pd
import os
import time
from datetime import datetime
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor, as_completed
from pytz import timezone

# ================= 配置区 =================
# 时间范围 (UTC+8)
START_DATE = "2025-07-01 00:00:00"
END_DATE   = "2026-05-01 00:00:00"

# 颗粒度 (日线)
INTERVAL = "1d"

# 线程数 (Binance 权重很高，开 10-20 没问题)
MAX_WORKERS = 10

# 输出文件名
OUTPUT_FILE = "binance_usdt_rank.csv"
# =========================================

def get_all_usdt_pairs():
    """获取所有 USDT 现货交易对"""
    url = "https://api.binance.com/api/v3/exchangeInfo"
    try:
        res = requests.get(url, timeout=10)
        data = res.json()
        pairs = []
        for s in data['symbols']:
            if (s['symbol'].endswith('USDT') and 
                s['status'] == 'TRADING' and 
                s['isSpotTradingAllowed'] and
                'UP' not in s['symbol'] and 
                'DOWN' not in s['symbol'] and
                'BEAR' not in s['symbol'] and
                'BULL' not in s['symbol']):
                pairs.append(s['symbol'])
        return sorted(pairs)
    except Exception as e:
        print(f"❌ 获取交易对列表失败: {e}")
        return []

def fetch_pair_volume(symbol):
    """
    下载单只交易对数据，并计算总成交额
    """
    url = "https://api.binance.com/api/v3/klines"
    
    # 1. 处理时间 (UTC+8 -> UTC Timestamp)
    tz = timezone('Asia/Shanghai')
    dt_start = tz.localize(pd.to_datetime(START_DATE))
    dt_end = tz.localize(pd.to_datetime(END_DATE))
    
    ts_start = int(dt_start.timestamp() * 1000)
    ts_end = int(dt_end.timestamp() * 1000)

    # 2. 请求参数
    # 270天 < 1000限制，所以一次请求即可
    params = {
        "symbol": symbol,
        "interval": INTERVAL,
        "startTime": ts_start,
        "endTime": ts_end,
        "limit": 1000 
    }

    try:
        res = requests.get(url, params=params, timeout=10)
        data = res.json()
        
        # 错误处理
        if isinstance(data, dict) and 'code' in data:
            return None

        if not data:
            return None

        # 3. 计算总成交额
        # Binance K线结构中，索引 7 是 Quote Asset Volume (USDT成交额)
        total_volume = 0.0
        for kline in data:
            # float转换
            total_volume += float(kline[7])

        # 4. 额外拉一根"史上最早日线"，用于判断真实上市时间 (UTC+8 日期字符串)
        first_kline_date = None
        try:
            params_first = {
                "symbol": symbol,
                "interval": "1d",
                "startTime": 0,   # Binance 会从该交易对历史最早开始返回
                "limit": 1
            }
            res_first = requests.get(url, params=params_first, timeout=10)
            data_first = res_first.json()
            if isinstance(data_first, list) and len(data_first) > 0:
                open_time_ms = data_first[0][0]
                # UTC 毫秒 -> UTC+8 日期字符串
                dt_local = pd.to_datetime(open_time_ms, unit='ms', utc=True).tz_convert('Asia/Shanghai')
                first_kline_date = dt_local.strftime('%Y-%m-%d')
        except Exception:
            first_kline_date = None

        return {
            "symbol": symbol,
            "total_usdt_volume": int(total_volume), # 取整，方便看
            "days_count": len(data), # 观察窗口内有数据的天数
            "first_kline_date": first_kline_date, # 史上最早日线日期 (UTC+8)
            "start_date": START_DATE[:10],
            "end_date": END_DATE[:10]
        }

    except Exception as e:
        # print(f"Err: {symbol} {e}") # 保持静默，最后统计
        return None

def main():
    print("🔍 正在获取 Binance USDT 交易对列表...")
    pairs = get_all_usdt_pairs()
    print(f"✅ 找到 {len(pairs)} 个交易对")
    print(f"📅 统计区间: {START_DATE} ~ {END_DATE}")
    print(f"🚀 启动多线程统计 (线程数: {MAX_WORKERS})...")

    results = []
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # 提交任务
        future_to_symbol = {executor.submit(fetch_pair_volume, s): s for s in pairs}
        
        # 进度条
        pbar = tqdm(total=len(pairs), unit="个")
        
        for future in as_completed(future_to_symbol):
            res = future.result()
            if res:
                results.append(res)
            pbar.update(1)
        pbar.close()

    # --- 数据处理与保存 ---
    print("\n📊 正在排序和保存...")
    df = pd.DataFrame(results)
    
    if df.empty:
        print("❌ 未获取到任何数据")
        return

    # 1. 按成交金额倒序排序 (关键步骤)
    df = df.sort_values(by='total_usdt_volume', ascending=False).reset_index(drop=True)
    
    # 2. 计算日均成交额 (可选，但很有用)
    df['avg_daily_volume'] = (df['total_usdt_volume'] / df['days_count']).astype(int)

    # 3. 保存
    full_path = os.path.join(os.getcwd(), OUTPUT_FILE)
    df.to_csv(full_path, index=False, encoding='utf-8-sig')

    print(f"💾 文件已保存: {full_path}")
    print("-" * 30)
    print("🏆 成交额 Top 10:")
    # 打印前10名，方便预览
    print(df[['symbol', 'total_usdt_volume', 'avg_daily_volume']].head(10).to_string(index=False))

if __name__ == "__main__":
    main()