import pandas as pd
import os
import time
import warnings
from datetime import datetime
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor, as_completed

# 屏蔽警告
warnings.simplefilter(action='ignore', category=FutureWarning)

# ================= 配置区 =================
CURRENT_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

BASE_ROOT  = os.environ.get('CRYPTO_DATA_DIR', os.path.expanduser('~/crypto_data'))
SOURCE_DIR = os.path.join(BASE_ROOT, '1m')
SYMBOL_LIST_FILE = os.path.join(CURRENT_SCRIPT_DIR, "target_universe_final.csv")
ERROR_LOG_FILE   = os.path.join(CURRENT_SCRIPT_DIR, "derived_daily_error.txt")

# 目标时间框架 (UTC+8 基准, 与 10 号保持完全一致)
TARGET_TIMEFRAMES = ['5m', '15m', '30m', '1h', '4h', '1d']

# 重算最近 N 个月衍生数据 (与 08 号 REBUILD_RECENT_MONTHS 同义同步)
# 1m 在 08 号被重下最近 N 个月, 这里也对应重算 N 个月衍生数据
REBUILD_RECENT_MONTHS = 2

MAX_WORKERS = 12
# =========================================

def log_error(msg):
    timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    with open(ERROR_LOG_FILE, "a") as f:
        f.write(f"[{timestamp}] {msg}\n")

def get_resample_rule(tf):
    """
    timeframe 字符串 → pandas resample 规则字符串
      '5m'/'15m'/'30m' -> '5min'/'15min'/'30min'
      '1h'/'4h'        -> '1h'/'4h'    (pandas 接受小写 h)
      '1d'             -> '1D'         (用大写 D, 兼容 pandas 各版本)
    """
    if tf.endswith('m'):
        return tf.replace('m', 'min')
    if tf.endswith('h'):
        return tf
    if tf.endswith('d'):
        return tf.replace('d', 'D')
    return tf

def resample_dataframe(df_1m, rule):
    agg_dict = {
        'open': 'first', 'high': 'max', 'low': 'min', 'close': 'last',
        'volume': 'sum', 'quote_asset_volume': 'sum',
        'number_of_trades': 'sum', 'taker_buy_base': 'sum', 'taker_buy_quote': 'sum'
    }
    for col in agg_dict.keys():
        if col not in df_1m.columns: df_1m[col] = 0.0

    df_res = df_1m.resample(rule, on='open_time', label='left', closed='left').agg(agg_dict)
    return df_res.dropna().reset_index()

def process_one_symbol(symbol):
    """
    单币种增量更新: 只重算最近 REBUILD_RECENT_MONTHS 个月的衍生数据.
    返回 (symbol, files_processed, writes_ok, writes_failed) 用于汇总.
    """
    source_symbol_dir = os.path.join(SOURCE_DIR, symbol)
    if not os.path.exists(source_symbol_dir):
        log_error(f"{symbol} 1m 源目录不存在 (可能新币尚未跑过 08 号)")
        return (symbol, 0, 0, 0)

    files = sorted([f for f in os.listdir(source_symbol_dir) if f.endswith(".parquet")])
    if not files:
        log_error(f"{symbol} 1m 源目录为空")
        return (symbol, 0, 0, 0)

    # 【关键】只处理最近 REBUILD_RECENT_MONTHS 个月的文件
    # 与 08 号 REBUILD_RECENT_MONTHS 同义同步: 1m 重下了多少月, 衍生数据就重算多少月
    recent_files = files[-REBUILD_RECENT_MONTHS:]

    files_processed = 0
    writes_ok = 0
    writes_failed = 0

    for file_name in recent_files:
        source_path = os.path.join(source_symbol_dir, file_name)
        try:
            df_1m = pd.read_parquet(source_path)
            if not pd.api.types.is_datetime64_any_dtype(df_1m['open_time']):
                df_1m['open_time'] = pd.to_datetime(df_1m['open_time'])
        except Exception as e:
            log_error(f"{symbol} {file_name} 读取 1m 失败, 跳过该月: {e}")
            continue

        for tf in TARGET_TIMEFRAMES:
            target_symbol_dir = os.path.join(BASE_ROOT, tf, symbol)
            os.makedirs(target_symbol_dir, exist_ok=True)
            target_path = os.path.join(target_symbol_dir, file_name)
            temp_path   = target_path + ".tmp"

            rule = get_resample_rule(tf)
            try:
                df_res = resample_dataframe(df_1m, rule)
                # 原子写入: tmp -> rename
                df_res.to_parquet(temp_path, compression='snappy')
                os.replace(temp_path, target_path)
                writes_ok += 1
            except Exception as e:
                log_error(f"{symbol} {file_name} -> {tf} 合成失败: {e}")
                writes_failed += 1
                if os.path.exists(temp_path):
                    try: os.remove(temp_path)
                    except: pass

        files_processed += 1

    return (symbol, files_processed, writes_ok, writes_failed)

def main():
    # 清空旧错误日志
    if os.path.exists(ERROR_LOG_FILE):
        os.remove(ERROR_LOG_FILE)

    if not os.path.exists(SOURCE_DIR):
        print(f"❌ 源目录不存在: {SOURCE_DIR}")
        return

    if not os.path.exists(SYMBOL_LIST_FILE):
        print(f"❌ 找不到清单 {SYMBOL_LIST_FILE}")
        return

    # CSV 驱动: 只处理 universe 里的币 (与 04b/08/10 一致)
    df_list = pd.read_csv(SYMBOL_LIST_FILE)
    all_symbols = sorted(df_list['symbol'].astype(str).str.upper().tolist())

    print("=" * 50)
    print(f"🚀 衍生数据增量更新 (11 号 / 日常增量模式)")
    print(f"📂 源目录: {SOURCE_DIR}")
    print(f"📋 清单: {SYMBOL_LIST_FILE} ({len(all_symbols)} 个币)")
    print(f"🎯 目标 timeframe: {TARGET_TIMEFRAMES}")
    print(f"⏱️  重算最近 {REBUILD_RECENT_MONTHS} 个月")
    print(f"🧵 并发线程: {MAX_WORKERS}")
    print("=" * 50)

    total_files = 0
    total_writes_ok = 0
    total_writes_failed = 0
    failed_symbols = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(process_one_symbol, s): s for s in all_symbols}

        pbar = tqdm(total=len(all_symbols), desc="计算进度", unit="币", mininterval=0.3)
        skipped_symbols = []
        for future in as_completed(futures):
            try:
                symbol, fp, wok, wfail = future.result()
                total_files += fp
                total_writes_ok += wok
                total_writes_failed += wfail
                if fp == 0:
                    # 跳过 (无 1m 源目录 / 空目录), 不算成功
                    skipped_symbols.append(symbol)
                    tqdm.write(f"  ⚠️  [{symbol}] 跳过 (无 1m 数据, 见 {os.path.basename(ERROR_LOG_FILE)})")
                elif wfail > 0:
                    failed_symbols.append(symbol)
                    tqdm.write(f"  ❌ [{symbol}] {fp} 月文件, 写成功 {wok}, 失败 {wfail}")
                else:
                    tqdm.write(f"  ✅ [{symbol}] {fp} 月文件, 写 {wok} 个 parquet")
            except Exception as e:
                tqdm.write(f"  ❌ 线程异常: {e}")
            finally:
                pbar.update(1)
        pbar.close()

    # === 终极总结 ===
    print("\n" + "=" * 50)
    print("📋 11 号衍生数据增量更新 — 最终总结")
    print("=" * 50)
    print(f"  币种数:           {len(all_symbols)}")
    print(f"  处理 1m 月文件:   {total_files} 个 (期望 ≈ {len(all_symbols)} × {REBUILD_RECENT_MONTHS} = {len(all_symbols) * REBUILD_RECENT_MONTHS})")
    print(f"  生成衍生 parquet: {total_writes_ok} 个 (期望 ≈ {total_files} × {len(TARGET_TIMEFRAMES)} = {total_files * len(TARGET_TIMEFRAMES)})")
    print(f"  失败的写入:       {total_writes_failed} 个")
    print(f"  跳过的币种:       {len(skipped_symbols)} 个")
    if skipped_symbols:
        print(f"     └─ 跳过列表: {skipped_symbols[:10]}{'...' if len(skipped_symbols) > 10 else ''}")
    if failed_symbols:
        print(f"  ⚠️  有失败的币种 ({len(failed_symbols)} 个): {failed_symbols[:10]}{'...' if len(failed_symbols) > 10 else ''}")
    if skipped_symbols or failed_symbols:
        print(f"  📄 详见 {ERROR_LOG_FILE}")
    if total_writes_failed == 0 and len(skipped_symbols) == 0:
        print(f"\n  🎉 PASS — 全部增量衍生数据更新成功, 0 失败 0 跳过")
    elif total_writes_failed > 0:
        print(f"\n  ❌ FAIL — 有 {total_writes_failed} 个文件写入失败, 请查看日志")
    else:
        print(f"\n  ⚠️  PASS WITH SKIPS — 写入全部成功, 但有 {len(skipped_symbols)} 个币因无 1m 数据被跳过")
    print("=" * 50)

if __name__ == "__main__":
    main()