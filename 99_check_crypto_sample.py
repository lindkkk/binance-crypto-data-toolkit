import pandas as pd
import os
import random
import shutil
from datetime import datetime

# ================= 🔍 配置区 =================
BASE_ROOT = os.environ.get('CRYPTO_DATA_DIR', os.path.expanduser('~/crypto_data'))
TIMEFRAMES = ['1m', '5m', '15m', '30m', '1h', '4h', '1d']
OUTPUT_DIR = "debug_samples"  # 结果输出目录
# ============================================

def get_random_symbol():
    """从 1m 目录随机选一只币"""
    source_dir = os.path.join(BASE_ROOT, "1m")
    if not os.path.exists(source_dir):
        return None
    
    symbols = [d for d in os.listdir(source_dir) if os.path.isdir(os.path.join(source_dir, d))]
    if not symbols:
        return None
    return random.choice(symbols)

def get_latest_parquet(symbol_path):
    """获取目录下最新的一个 parquet 文件"""
    if not os.path.exists(symbol_path):
        return None
    files = sorted([f for f in os.listdir(symbol_path) if f.endswith(".parquet")])
    if not files:
        return None
    return os.path.join(symbol_path, files[-1])

def main():
    # 1. 准备环境
    if os.path.exists(OUTPUT_DIR):
        shutil.rmtree(OUTPUT_DIR) # 清空旧的抽检结果
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    print(f"🎲 正在随机抽取币种...")
    
    # 2. 选币
    symbol = get_random_symbol()
    if not symbol:
        print("❌ 错误：找不到任何币种数据！")
        return
    print(f"🎯 选中目标: {symbol}")

    # 3. 确定“最新一天”是哪天 (基于 1m 数据)
    path_1m = os.path.join(BASE_ROOT, "1m", symbol)
    latest_file_1m = get_latest_parquet(path_1m)
    
    if not latest_file_1m:
        print(f"❌ 错误：{symbol} 的 1m 数据为空")
        return

    try:
        df_1m = pd.read_parquet(latest_file_1m)
        if df_1m.empty:
            print("❌ 1m 文件为空")
            return
        
        # 确保时间类型
        if not pd.api.types.is_datetime64_any_dtype(df_1m['open_time']):
            df_1m['open_time'] = pd.to_datetime(df_1m['open_time'])
            
        # 获取最后一天的数据日期 (YYYY-MM-DD)
        target_date = df_1m['open_time'].max().date()
        target_date_str = target_date.strftime('%Y-%m-%d')
        
        print(f"📅 锁定抽检日期: {target_date_str}")
        print("-" * 40)

    except Exception as e:
        print(f"❌ 读取 1m 数据失败: {e}")
        return

    # 4. 遍历所有周期，提取该日期数据并导出 + 命令行 OHLC 摘要
    print(f"{'tf':<5} {'状态':<4} {'行数':>5}  {'O':>10}  {'H':>10}  {'L':>10}  {'C':>10}  {'V':>14}")
    print("-" * 90)

    saved_count = 0
    for tf in TIMEFRAMES:
        tf_dir = os.path.join(BASE_ROOT, tf, symbol)
        # 用 1m 的月份文件名匹配其它周期的同名文件 (合成保证文件名一致)
        filename = os.path.basename(latest_file_1m)
        target_file = os.path.join(tf_dir, filename)

        if not os.path.exists(target_file):
            print(f"{tf:<5} ⚠️    -    文件不存在 (可能还未合成)")
            continue

        try:
            df = pd.read_parquet(target_file)
            if not pd.api.types.is_datetime64_any_dtype(df['open_time']):
                df['open_time'] = pd.to_datetime(df['open_time'])

            # 筛选出 target_date 这一天 (UTC+8 自然日)
            daily_df = df[df['open_time'].dt.date == target_date].copy()

            if daily_df.empty:
                print(f"{tf:<5} ⚠️    -    该日无数据")
                continue

            # 导出 CSV
            csv_name = f"{target_date_str}_{symbol}_{tf}.csv"
            save_path = os.path.join(OUTPUT_DIR, csv_name)
            daily_df.to_csv(save_path, index=False)
            saved_count += 1

            # 命令行 OHLC 摘要 (该日全部 K 线聚合)
            o = float(daily_df['open'].iloc[0])
            h = float(daily_df['high'].max())
            l = float(daily_df['low'].min())
            c = float(daily_df['close'].iloc[-1])
            v = float(daily_df['volume'].sum())
            print(f"{tf:<5} ✅   {len(daily_df):>5}  {o:>10.4f}  {h:>10.4f}  {l:>10.4f}  {c:>10.4f}  {v:>14.2f}")

        except Exception as e:
            print(f"{tf:<5} ❌    -    失败: {e}")

    print("-" * 90)
    print(f"🎉 抽检完成！共 {saved_count} 个 CSV 已写入 [{OUTPUT_DIR}/] 文件夹")
    print(f"📂 可以下载到本地用 Excel 逐根 K 线检查 OHLCV 是否合理")

if __name__ == "__main__":
    main()