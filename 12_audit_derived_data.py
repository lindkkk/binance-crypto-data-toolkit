import pandas as pd
import os
import warnings
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
from pytz import timezone
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor, as_completed

# 屏蔽不必要的警告，保持控制台清爽
warnings.filterwarnings('ignore')

# ================= 配置区 =================
BASE_ROOT = os.environ.get('CRYPTO_DATA_DIR', os.path.expanduser('~/crypto_data'))
SYMBOL_LIST_FILE = "target_universe_final.csv"
REPORT_FILE = "audit_12_report.csv"   # CSV 详细报告输出路径

# 目标时间框架 (与 10/11 号严格对齐)
TARGET_TIMEFRAMES = ['5m', '15m', '30m', '1h', '4h', '1d']

# 审计月份范围 (UTC+8 基准, 与 09 号 AUDIT_RECENT_MONTHS 同名同义)
# 2  = 默认: 本月 + 上月  (与 08/11 号 REBUILD_RECENT_MONTHS=2 对齐)
# 5  = 最近 5 个月
# 12 = 过去一年
# 0  = 全历史 (每币种每个 tf 的所有月份逐一审计)
AUDIT_RECENT_MONTHS = 2

# 审计并发数
MAX_WORKERS = 16
# =========================================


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


def get_pandas_freq(tf):
    """
    timeframe 字符串 → pandas date_range 的频率字符串
      '5m'/'15m'/'30m' -> '5min'/'15min'/'30min'
      '1h'/'4h'        -> '1h'/'4h'
      '1d'             -> '1D'  (大写 D 跨 pandas 版本兼容)
    """
    if tf.endswith('m'):
        return tf.replace('m', 'min')
    if tf.endswith('h'):
        return tf
    if tf.endswith('d'):
        return tf.replace('d', 'D')
    return tf


def check_one_symbol(symbol, tf, target_months):
    """
    检查单个币种、单个 timeframe 的连续性.
    target_months=None 表示全历史模式: 用该币种该 tf 已有的所有 parquet 文件.
    """
    safe_symbol = symbol.replace('/', '')
    dir_path = os.path.join(BASE_ROOT, tf, safe_symbol)

    res = {
        "symbol": symbol,
        "timeframe": tf,
        "status": "OK",
        "msg": "",
        "last_dt": None,
        "missing_count_total": 0,
        "files_audited": 0,
    }

    if not os.path.exists(dir_path):
        res["status"] = "❌ 目录缺失"
        return res

    files = sorted([f for f in os.listdir(dir_path) if f.endswith(".parquet")])
    if not files:
        res["status"] = "⚠️ 无文件"
        return res

    # 1. 获取最后时间
    try:
        last_file = os.path.join(dir_path, files[-1])
        df_tail = pd.read_parquet(last_file, columns=['open_time'])
        if not df_tail.empty:
            res["last_dt"] = pd.to_datetime(df_tail['open_time'].iloc[-1])
    except Exception as e:
        res["status"] = "❌ 读取失败"
        res["msg"] = str(e)[:120]
        return res

    # 2. 决定要检查哪些月份
    if target_months is None:
        months_to_check = [f.replace('.parquet', '') for f in files]
    else:
        months_to_check = target_months

    pd_freq = get_pandas_freq(tf)

    for month in months_to_check:
        f_path = os.path.join(dir_path, f"{month}.parquet")
        if not os.path.exists(f_path):
            continue   # 该月份还没生成或不在生命周期内, 跳过

        try:
            df = pd.read_parquet(f_path, columns=['open_time'])
            if df.empty:
                continue

            res["files_audited"] += 1

            start_t = df['open_time'].min()
            end_t = df['open_time'].max()
            full_range = pd.date_range(start=start_t, end=end_t, freq=pd_freq)

            if len(df) != len(full_range):
                missing = len(full_range) - len(df)
                if res["status"] == "OK":
                    res["status"] = "❌ 有断档"
                res["missing_count_total"] += missing
                res["msg"] += f"{month} 缺 {missing} 根; "

        except Exception as e:
            res["status"] = "❌ 文件损坏"
            res["msg"] = f"{month}: {str(e)[:120]}"
            return res

    return res


def audit_timeframe(tf, all_symbols, target_months):
    """单个 timeframe 全 universe 审计, 返回 summary dict."""
    print(f"\n🔍 正在审计周期: [{tf}] ...")

    results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(check_one_symbol, s, tf, target_months): s for s in all_symbols}
        for future in tqdm(as_completed(futures), total=len(all_symbols), desc=f"{tf} 进度"):
            results.append(future.result())

    timestamps = [r['last_dt'] for r in results if r['last_dt'] is not None]

    summary = {
        'tf': tf,
        'total': len(results),
        'pass': 0,
        'fail': 0,
        'skip': 0,
        'missing': 0,
        'last_dt': None,
        'aligned': False,
        'results': results,
    }

    if not timestamps:
        print(f"   ⚠️ [{tf}] 未找到有效数据")
        summary['skip'] = len(results)
        return summary

    ts_counts = pd.Series(timestamps).value_counts()
    most_common = ts_counts.idxmax()

    issues   = [r for r in results if r['status'] != "OK" and "目录缺失" not in r['status'] and "无文件" not in r['status']]
    skipped  = [r for r in results if "目录缺失" in r['status'] or "无文件" in r['status']]
    laggards = [r for r in results if r['last_dt'] is not None and r['last_dt'] != most_common and r['status'] == "OK"]

    summary['fail'] = len(issues)
    summary['skip'] = len(skipped)
    summary['pass'] = summary['total'] - summary['fail'] - summary['skip']
    summary['missing'] = sum(r['missing_count_total'] for r in results)
    summary['last_dt'] = most_common
    summary['aligned'] = (len(ts_counts) == 1)

    if not issues and not laggards and not skipped:
        print(f"   ✅ 完美! 所有 {len(results)} 个币种连续且对齐于 {most_common}")
    else:
        if issues:
            print(f"   ❌ 发现 {len(issues)} 个错误:")
            for i in issues[:10]:
                print(f"      - {i['symbol']}: {i['status']} {i['msg']}")
            if len(issues) > 10:
                print(f"      ... 还有 {len(issues) - 10} 个 (详见 CSV)")
        if skipped:
            print(f"   ⚠️ {len(skipped)} 个币缺该 tf 数据 (可能新币尚未合成): {[s['symbol'] for s in skipped[:5]]}")
        if laggards:
            print(f"   ⚠️ {len(laggards)} 个时间未对齐 (示例 5 个):")
            for l in laggards[:5]:
                print(f"      - {l['symbol']} 停在 {l['last_dt']}")

    return summary


def main():
    if not os.path.exists(SYMBOL_LIST_FILE):
        print("❌ 未找到清单文件")
        return

    df = pd.read_csv(SYMBOL_LIST_FILE)
    all_symbols = df['symbol'].tolist()
    target_months = get_check_months(AUDIT_RECENT_MONTHS)

    print("=" * 60)
    print(f"🕵️‍♂️ 12 号衍生数据多周期审计")
    print(f"🎯 目标: {len(all_symbols)} 个币种 × {len(TARGET_TIMEFRAMES)} 个 timeframe")
    print(f"📋 timeframe: {TARGET_TIMEFRAMES}")
    if target_months is None:
        print(f"📅 审计范围: 全历史 (AUDIT_RECENT_MONTHS=0)")
    else:
        print(f"📅 审计范围: 最近 {AUDIT_RECENT_MONTHS} 个月 = {target_months}")
    print("=" * 60)

    summaries = []
    all_results = []
    for tf in TARGET_TIMEFRAMES:
        s = audit_timeframe(tf, all_symbols, target_months)
        summaries.append(s)
        all_results.extend(s['results'])

    # === CSV 详细报告 ===
    rows = []
    for r in all_results:
        rows.append({
            'symbol': r['symbol'],
            'timeframe': r['timeframe'],
            'status': r['status'],
            'last_dt': r['last_dt'],
            'files_audited': r['files_audited'],
            'missing_count_total': r['missing_count_total'],
            'msg': r['msg'].strip(),
        })
    rep_df = pd.DataFrame(rows).sort_values(
        by=['missing_count_total', 'timeframe', 'symbol'],
        ascending=[False, True, True],
    )
    rep_df.to_csv(REPORT_FILE, index=False, encoding='utf-8-sig')

    # === 跨 timeframe 总结 ===
    print("\n" + "=" * 60)
    print("📋 12 号衍生数据审计 — 跨 timeframe 总结")
    print("=" * 60)
    range_desc = "全历史" if target_months is None else f"最近 {AUDIT_RECENT_MONTHS} 月"
    print(f"  审计范围: {range_desc}\n")

    print(f"  {'timeframe':<10} {'PASS':>10} {'FAIL':>6} {'跳过':>6} {'缺K线':>8}  {'最末时间':<20}")
    print(f"  {'-'*10} {'-'*10} {'-'*6} {'-'*6} {'-'*8}  {'-'*20}")

    total_pass = total_fail = total_skip = total_missing = 0
    for s in summaries:
        last_str = str(s['last_dt'])[:19] if s['last_dt'] is not None else 'N/A'
        align_mark = '' if s.get('aligned', True) else ' ⚠未对齐'
        # 先把嵌套字符串预算出来, 避免 Python 3.10 f-string 嵌套同种引号报错
        pass_str = f"{s['pass']}/{s['total']}"
        print(f"  {s['tf']:<10} {pass_str:>10} {s['fail']:>6} {s['skip']:>6} {s['missing']:>8}  {last_str}{align_mark}")
        total_pass += s['pass']
        total_fail += s['fail']
        total_skip += s['skip']
        total_missing += s['missing']

    print(f"  {'-'*10} {'-'*10} {'-'*6} {'-'*6} {'-'*8}")
    total_pass_str = f"{total_pass}/{len(all_symbols) * len(TARGET_TIMEFRAMES)}"
    print(f"  {'合计':<10} {total_pass_str:>10} {total_fail:>6} {total_skip:>6} {total_missing:>8}")

    print(f"\n📝 详细报告: {REPORT_FILE} ({len(rows)} 行)")

    if total_fail == 0 and total_missing == 0 and total_skip == 0:
        print(f"\n  🎉 PASS — 全部 {len(TARGET_TIMEFRAMES)} 个 timeframe × {len(all_symbols)} 个币 100% 合格")
    elif total_fail == 0 and total_missing == 0:
        print(f"\n  ⚠️ PASS WITH SKIPS — 数据连续, 但有 {total_skip} 个 (币×tf) 没数据")
    else:
        print(f"\n  ❌ FAIL — 累计 {total_fail} 个 (币×tf) 有断档, {total_missing} 根 K 线缺失")
    print("=" * 60)


if __name__ == "__main__":
    main()
