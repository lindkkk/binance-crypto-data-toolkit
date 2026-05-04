import requests
import pandas as pd
import time
import os
from datetime import datetime, timedelta
from tqdm import tqdm
from pytz import timezone

# ================= 配置区 =================
SYMBOL = "BTCUSDT" 
INTERVAL = "1m"  # 改为 1分钟

# 测试时间段 (UTC+8 北京时间)
START_DATE = "2025-11-21 00:00:00"
END_DATE   = "2025-11-25 00:00:00"

INPUT_TIMEZONE = 'Asia/Shanghai'
# =========================================

def get_binance_klines(symbol, interval, start_str, end_str, limit=1000, input_timezone='Asia/Shanghai'):
    url = "https://api.binance.com/api/v3/klines"
    df = pd.DataFrame()

    # 1. 时间处理
    tz = timezone(input_timezone)
    start_dt = tz.localize(pd.to_datetime(start_str))
    end_dt = tz.localize(pd.to_datetime(end_str))
    
    # 转换为 UTC 毫秒时间戳
    start_ts = int(start_dt.timestamp() * 1000)
    end_ts = int(end_dt.timestamp() * 1000)
    
    print(f"🌍 连接 Binance (香港节点)...")
    print(f"⏱️  频率: {interval} | 限制: 单次 {limit} 根")
    print(f"📅 范围: {start_str} -> {end_str}")

    # 预估请求次数
    # 1分钟线 = 每天 1440 根。Binance每次给1000根。
    # 所以每天大约需要请求 1.5 次。
    duration_min = (end_dt - start_dt).total_seconds() / 60
    # 简单的进度条估算
    estimated_requests = int(duration_min // limit) + 2

    with tqdm(total=estimated_requests, desc="🚀 极速下载中", unit="页") as pbar:
        while start_ts < end_ts:
            params = {
                "symbol": symbol.upper(),
                "interval": interval,
                "startTime": start_ts,
                "endTime": end_ts,
                "limit": limit
            }

            try:
                # 发送请求
                # 10秒超时足够了，Binance通常在0.5秒内响应
                res = requests.get(url, params=params, timeout=10)
                
                if res.status_code != 200:
                    print(f"\n❌ API 报错: {res.status_code} - {res.text}")
                    break
                
                data = res.json()

                if not data:
                    print("\n⚠️ 本页数据为空 (可能已到达最新时间)。")
                    break

                # 转换数据
                temp_df = pd.DataFrame(data, columns=[
                    "open_time", "open", "high", "low", "close", "volume",
                    "close_time", "quote_asset_volume", "number_of_trades",
                    "taker_buy_base", "taker_buy_quote", "ignore"
                ])
                
                df = pd.concat([df, temp_df], ignore_index=True)

                # 更新游标：取最后一条数据的 Close Time + 1ms 作为下一次的 Start Time
                # 这是最精准的衔接方式，防止漏数据
                last_close_ts = data[-1][6]
                start_ts = last_close_ts + 1
                
                pbar.update(1)
                
                # === 限速控制 ===
                # Binance 限频：单IP 1200请求/分钟 (甚至更高)
                # 单线程不可能跑满，这里 sleep 0.05s 只是为了礼貌，几乎不影响速度
                time.sleep(0.05) 

            except Exception as e:
                print(f"\n❌ 网络异常: {e}")
                time.sleep(1) # 报错了就歇一会

    if df.empty:
        return df

    # --- 数据清洗 ---
    print("🧹 清洗数据 & 时区转换...")
    
    # 1. UTC 时间戳 -> UTC+8 字符串时间
    df["open_time"] = pd.to_datetime(df["open_time"], unit='ms', utc=True).dt.tz_convert(input_timezone).dt.tz_localize(None)
    
    # 2. 丢弃列 (保留 quote_asset_volume 即 USDT 成交额)
    columns_to_drop = ['volume', 'close_time', 'taker_buy_base', 'ignore']
    df = df.drop(columns=columns_to_drop, errors='ignore')
    
    # 3. 数值处理
    # 确保价格列是 float (API返回的是字符串)
    for col in ['open', 'high', 'low', 'close']:
        df[col] = df[col].astype(float)
        
    df['quote_asset_volume'] = df['quote_asset_volume'].astype(float).round(0).astype(int)
    df['taker_buy_quote'] = df['taker_buy_quote'].astype(float).round(0).astype(int)

    return df

def main():
    # 执行
    df = get_binance_klines(SYMBOL, INTERVAL, START_DATE, END_DATE, input_timezone=INPUT_TIMEZONE)

    if df.empty:
        print("❌ 下载失败或无数据。")
        return

    # 保存 CSV
    filename_start = START_DATE.replace(' ', '_').replace(':', '-')
    filename_end = END_DATE.replace(' ', '_').replace(':', '-')
    csv_filename = f"{SYMBOL}_{INTERVAL}_{filename_start}_{filename_end}.csv"
    
    full_path = os.path.join(os.getcwd(), csv_filename)
    df.to_csv(full_path, index=False, encoding='utf-8-sig')
    
    print(f"\n✅ 测试成功！")
    print(f"📂 保存路径: {full_path}")
    print(f"📊 总行数: {len(df)}")
    print("-" * 20)
    print(df.head(3)) # 打印前3行看看

if __name__ == "__main__":
    main()