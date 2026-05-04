import pandas as pd
import os
import time
import warnings
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
from pytz import timezone
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor, as_completed

# 忽略不必要的 pyarrow 警告，保持控制台清爽
warnings.filterwarnings('ignore')

# ================= 配置区 =================
DATA_ROOT = os.environ.get('CRYPTO_DATA_DIR', os.path.expanduser('~/crypto_data'))
BASE_DIR = os.path.join(DATA_ROOT, '1m')
SYMBOL_LIST_FILE = "target_universe_final.csv"
REPORT_FILE = "audit_09_report.csv"   # CSV 详细报告输出路径

# 审计月份范围 (UTC+8 基准)
# 2  = 默认: 本月 + 上月  (与 08 号 REBUILD_RECENT_MONTHS=2 对齐)
# 5  = 最近 5 个月
# 12 = 过去一年
# 0  = 全历史 (每币种每个月份逐一审计, 慢但彻底, 推荐冷启动后跑一次)
AUDIT_RECENT_MONTHS = 12

# 审计并发数
MAX_WORKERS = 18
# =========================================

# ... (后面的代码保持不变) ...

def get_check_months(n=2):
    """
    返回最近 N 个月的字符串列表 (UTC+8 基准, 按时间顺序).
    n=0 表示全历史模式 (返回 None, 调用方按各币种已有文件逐一审计).
    """
    if n == 0:
        return None

    tz = timezone('Asia/Shanghai')
    now_local = datetime.now(tz)
    this_month_first = now_local.replace(day=1, hour=0, minute=0, second=0, microsecond=0)

    months = []
    for i in range(n - 1, -1, -1):
        target = this_month_first - relativedelta(months=i)
        months.append(target.strftime('%Y%m'))
    return months

def check_symbol_integrity(symbol, target_months):
    """
    对单个币种进行深度体检
    """
    safe_symbol = symbol.replace('/', '')
    dir_path = os.path.join(BASE_DIR, safe_symbol)
    
    result = {
        "symbol": symbol,
        "last_dt": None,
        "missing_ranges": [],
        "missing_count_total": 0,
        "files_audited": 0,        # 实际审计的 parquet 文件数 (用于可视化"真的跑了多少")
        "status": "OK"
    }

    if not os.path.exists(dir_path):
        result["status"] = "❌ 无目录"
        return result

    files = sorted([f for f in os.listdir(dir_path) if f.endswith(".parquet")])
    if not files:
        result["status"] = "⚠️ 目录空"
        return result

    # --- 1. 获取最后时间点 ---
    try:
        last_file = os.path.join(dir_path, files[-1])
        df_tail = pd.read_parquet(last_file, columns=['open_time'])
        if not df_tail.empty:
            result["last_dt"] = pd.to_datetime(df_tail['open_time'].iloc[-1])
    except Exception:
        result["status"] = "❌ 读取尾部失败"
        return result

    # --- 2. 深度检查指定月份的连续性 ---
    # target_months=None 表示全历史模式: 用该币种已有的所有 parquet 文件
    if target_months is None:
        months_to_check = [f.replace('.parquet', '') for f in files]
    else:
        months_to_check = target_months

    for month_str in months_to_check:
        file_path = os.path.join(dir_path, f"{month_str}.parquet")
        if not os.path.exists(file_path):
            continue
            
        try:
            # 读取整个文件的时间列
            df = pd.read_parquet(file_path, columns=['open_time'])
            if df.empty: continue

            result["files_audited"] += 1   # 记录"真的读了 + 检查了"的文件数

            # 生成理论上的完整时间序列 (1分钟频度)
            # Binance 的数据通常没有休市，应该是连续的
            start_t = df['open_time'].min()
            end_t = df['open_time'].max()

            # 理论长度
            expected_len = int((end_t - start_t).total_seconds() / 60) + 1
            actual_len = len(df)
            
            if actual_len != expected_len:
                # 发现缺失，找出具体缺了哪些
                full_range = pd.date_range(start=start_t, end=end_t, freq='1min')
                missing = full_range.difference(pd.to_datetime(df['open_time']))

                if len(missing) > 0:
                    msg = f"{month_str} 缺 {len(missing)} 根K线"
                    result["missing_ranges"].append(msg)
                    result["missing_count_total"] += len(missing)
                    result["status"] = "❌ 有遗漏"

        except Exception as e:
            result["status"] = f"❌ 文件损坏 {month_str}"

    return result

def main():
    if not os.path.exists(SYMBOL_LIST_FILE):
        print("❌ 找不到清单文件")
        return

    df_list = pd.read_csv(SYMBOL_LIST_FILE)
    all_symbols = df_list['symbol'].tolist()

    target_months = get_check_months(AUDIT_RECENT_MONTHS)

    print("="*50)
    print(f"🕵️‍♂️ 深度审计启动")
    print(f"🎯 目标: {len(all_symbols)} 个交易对 (来自 {SYMBOL_LIST_FILE})")
    if target_months is None:
        print(f"📅 审计范围: 全历史 (AUDIT_RECENT_MONTHS=0)")
    else:
        print(f"📅 审计范围: 最近 {AUDIT_RECENT_MONTHS} 个月 = {target_months}")
    print("="*50)
    
    audit_results = []
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(check_symbol_integrity, s, target_months): s for s in all_symbols}
        
        for future in tqdm(as_completed(futures), total=len(all_symbols), desc="审计进度"):
            audit_results.append(future.result())

    # === 生成报告 ===
    print("\n" + "="*50)
    print("📊 审计报告")
    print("="*50)

    # 1. 检查截止时间一致性
    timestamps = [r['last_dt'] for r in audit_results if r['last_dt'] is not None]
    
    if not timestamps:
        print("❌ 严重：没有获取到任何时间数据")
        return

    # 统计时间分布
    ts_series = pd.Series(timestamps)
    ts_counts = ts_series.value_counts()
    
    print(f"🕒 截止时间分布:")
    print(ts_counts)
    
    most_common_ts = ts_counts.idxmax()
    if len(ts_counts) == 1:
        print("\n✅ 完美！所有交易对截止时间完全一致。")
    else:
        print("\n⚠️ 警告：截止时间不一致！")
        # 找出掉队的
        laggards = [r for r in audit_results if r['last_dt'] != most_common_ts and r['last_dt'] is not None]
        if laggards:
            print(f"👇 掉队名单 ({len(laggards)}个):")
            for l in laggards:
                print(f"   - {l['symbol']}: {l['last_dt']}")

    # 2. 检查数据连续性 (遗漏)
    print("\n" + "-"*30)
    print("🔍 连续性检查 (Missing Bars):")

    issues = [r for r in audit_results if r['status'] != "OK" or r['missing_ranges']]

    # 描述本次审计范围 (动态, 不再硬编码)
    range_desc = "全历史" if target_months is None else f"最近 {AUDIT_RECENT_MONTHS} 月"

    if not issues:
        print(f"✅ 完美！{range_desc}数据全部连续，无断档。")
    else:
        print(f"❌ 发现 {len(issues)} 个交易对存在问题:")
        for item in issues:
            print(f"   🔴 {item['symbol']} -> {item['status']}")
            for msg in item['missing_ranges']:
                print(f"      └─ {msg}")

    # === CSV 详细报告 (改进 #4) ===
    report_rows = []
    for r in audit_results:
        report_rows.append({
            'symbol': r['symbol'],
            'last_dt': r['last_dt'],
            'status': r['status'],
            'files_audited': r['files_audited'],
            'missing_count_total': r['missing_count_total'],
            'missing_detail': '; '.join(r['missing_ranges']) if r['missing_ranges'] else '',
        })
    report_df = pd.DataFrame(report_rows).sort_values(
        by=['missing_count_total', 'symbol'], ascending=[False, True]
    )
    report_df.to_csv(REPORT_FILE, index=False, encoding='utf-8-sig')
    print(f"\n📝 详细报告已保存至: {REPORT_FILE} ({len(report_rows)} 行)")

    # === 终极总结 (改进 #6: 清晰 PASS/FAIL) ===
    total = len(audit_results)
    pass_count = total - len(issues)
    total_missing = sum(r['missing_count_total'] for r in audit_results)
    total_files = sum(r['files_audited'] for r in audit_results)

    print("\n" + "=" * 50)
    print("📋 09 号深度审计 — 最终总结")
    print("=" * 50)
    print(f"  审计范围:      {range_desc}")
    print(f"  实际审计文件:  {total_files} 个 parquet (跨 {total} 个币种)")
    print(f"  通过率:        {pass_count} / {total} 个币种")
    print(f"  问题币种:      {len(issues)}")
    print(f"  累计缺分钟数:  {total_missing}")
    print(f"  截止时间对齐:  {'✅ 全员一致' if len(ts_counts) == 1 else f'⚠️ {len(ts_counts)} 种不同进度'}")
    if not issues and total_missing == 0:
        print(f"\n  🎉 PASS — {range_desc}数据 100% 连续, 无任何缺失")
    else:
        print(f"\n  ❌ FAIL — 请查看 {REPORT_FILE} 的 missing_detail 列")
    print("=" * 50)

if __name__ == "__main__":
    main()