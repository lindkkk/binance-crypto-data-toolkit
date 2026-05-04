import os
import pandas as pd
from datetime import datetime
from dateutil.relativedelta import relativedelta

# ================= 配置区 =================
DATA_ROOT = os.environ.get('CRYPTO_DATA_DIR', os.path.expanduser('~/crypto_data'))
BASE_DIR = os.path.join(DATA_ROOT, '1m')
TARGET_LIST_FILE = "target_universe_final.csv"
# =========================================

def get_month_list(start_str, end_str):
    """生成两个年月字符串之间所有的月份列表 (e.g. ['202401', '202402'...])"""
    start = datetime.strptime(start_str, "%Y%m")
    end = datetime.strptime(end_str, "%Y%m")
    result = []
    while start <= end:
        result.append(start.strftime("%Y%m"))
        start += relativedelta(months=1)
    return result

def audit_data():
    if not os.path.exists(TARGET_LIST_FILE):
        print("❌ 找不到目标清单 CSV")
        return

    df = pd.read_csv(TARGET_LIST_FILE)
    symbols = df['symbol'].tolist()
    
    print(f"🕵️‍♂️ 开始审计 {len(symbols)} 个交易对的数据完整性...")
    print("-" * 40)

    # 统计计数器
    total_files = 0
    perfect_count = 0
    missing_history_count = 0 # 只是上市晚，不是错误
    broken_count = 0          # 中间有断档，这是错误
    empty_count = 0           # 完全没文件，这是错误

    # 现在的年月 (作为终点)
    # 数据预期最末月份 (与 04b 的 END_DATE_FULL = 2026-03-31 对齐)
    current_month = "202603"
    # 理论起跑线
    theoretical_start = "202301"

    audit_report = []

    for symbol in symbols:
        # BTC/USDT -> BTCUSDT
        safe_symbol = symbol.replace('/', '')
        dir_path = os.path.join(BASE_DIR, safe_symbol)
        
        status = "✅ 正常"
        note = ""
        
        if not os.path.exists(dir_path):
            status = "❌ 目录缺失"
            empty_count += 1
            audit_report.append({'symbol': symbol, 'status': status, 'start': '-', 'end': '-', 'missing': 'All'})
            continue

        # 获取所有 parquet 文件
        files = [f for f in os.listdir(dir_path) if f.endswith(".parquet")]
        files.sort()
        
        if not files:
            status = "⚠️ 目录为空"
            empty_count += 1
            audit_report.append({'symbol': symbol, 'status': status, 'start': '-', 'end': '-', 'missing': 'All'})
            continue

        total_files += len(files)
        
        # 提取文件中的月份
        months_existing = [f.replace('.parquet', '') for f in files]
        
        first_month = months_existing[0]
        last_month = months_existing[-1]
        
        # 生成该币种“生命周期内”理论上应该有的所有月份
        months_theoretical = get_month_list(first_month, last_month)
        
        # 检查是否有断档 (Set 差集)
        missing_months = sorted(list(set(months_theoretical) - set(months_existing)))
        
        if missing_months:
            status = "❌ 数据断档"
            note = f"缺失: {','.join(missing_months)}"
            broken_count += 1
        elif last_month < current_month:
             status = "⚠️ 更新滞后"
             note = f"只更新到 {last_month}"
             broken_count += 1
        else:
            # 连续性没问题，看看是不是新币
            if first_month > theoretical_start:
                status = "🆕 次新币"
                note = f"上市于 {first_month}"
                missing_history_count += 1
            else:
                status = "✅ 完美老币"
                perfect_count += 1

        audit_report.append({
            'symbol': symbol,
            'status': status,
            'first_month': first_month,
            'last_month': last_month,
            'file_count': len(files),
            'note': note
        })

    # --- 输出报告 ---
    print("\n" + "="*40)
    print("📊 审计总结")
    print("="*40)
    print(f"总目标数量: {len(symbols)}")
    print(f"📂 实际文件总数: {total_files} (你的 3173 应该在这里)")
    print("-" * 20)
    print(f"✅ 完美老币 (2023.01至今全有): {perfect_count}")
    print(f"🆕 次新币 (上市晚，但之后连续): {missing_history_count}")
    print(f"❌ 数据断档/滞后 (需要补录): {broken_count}")
    print(f"❌ 完全缺失 (下载失败): {empty_count}")
    
    # 保存详细报告到 CSV，方便你查看
    report_df = pd.DataFrame(audit_report)
    report_df.to_csv("audit_report.csv", index=False, encoding='utf-8-sig')
    print(f"\n📝 详细清单已保存至: audit_report.csv (请打开查看)")
    
    # 如果有断档，打印出来提醒
    if broken_count > 0 or empty_count > 0:
        print("\n⚠️  以下标的需要修复:")
        err_df = report_df[report_df['status'].str.contains('❌|⚠️')]
        print(err_df[['symbol', 'status', 'note']].to_string(index=False))

if __name__ == "__main__":
    audit_data()