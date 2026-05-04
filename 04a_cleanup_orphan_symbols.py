"""
04a_cleanup_orphan_symbols.py

Clean up orphan symbol folders: scan {DATA_ROOT}/{1m,5m,15m,30m,1h,4h,1d} and
delete subdirectories not in target_universe_final.csv (interactive confirmation).

Design:
1. Print preview list + size summary, require user 'yes' before deletion
2. Missing timeframe dirs are skipped gracefully
3. Case-insensitive symbol comparison
"""

import os
import shutil
import pandas as pd

# ================= Config =================
SYMBOL_LIST_FILE = "target_universe_final.csv"
# Data root: read env var CRYPTO_DATA_DIR, fallback to ~/crypto_data
DATA_ROOT = os.environ.get('CRYPTO_DATA_DIR', os.path.expanduser('~/crypto_data'))
TIMEFRAMES = ['1m', '5m', '15m', '30m', '1h', '4h', '1d']  # missing dirs skipped
# =========================================


def get_dir_size_mb(path):
    """返回目录占用大小 (MB)。失败时返回 -1。"""
    total = 0
    try:
        for dirpath, _, filenames in os.walk(path):
            for f in filenames:
                fp = os.path.join(dirpath, f)
                try:
                    total += os.path.getsize(fp)
                except OSError:
                    pass
    except Exception:
        return -1
    return total / (1024 * 1024)


def main():
    # 1. 读取目标清单
    if not os.path.exists(SYMBOL_LIST_FILE):
        print(f"❌ 未找到清单文件: {SYMBOL_LIST_FILE}")
        return

    df = pd.read_csv(SYMBOL_LIST_FILE)
    valid_symbols = set(df['symbol'].astype(str).str.upper().tolist())
    print(f"📖 目标清单: {len(valid_symbols)} 个币种 (来自 {SYMBOL_LIST_FILE})")
    print(f"📂 扫描根目录: {DATA_ROOT}")
    print(f"🕒 关注的时间框架: {TIMEFRAMES}")
    print("=" * 60)

    # 2. 扫描每个时间框架，找出孤立子目录
    orphans = []  # list of (tf, symbol, full_path, size_mb)

    for tf in TIMEFRAMES:
        tf_dir = os.path.join(DATA_ROOT, tf)
        if not os.path.isdir(tf_dir):
            print(f"  [{tf}] 目录不存在，跳过")
            continue

        subdirs = [d for d in os.listdir(tf_dir)
                   if os.path.isdir(os.path.join(tf_dir, d))]
        tf_orphans = [d for d in subdirs if d.upper() not in valid_symbols]

        print(f"  [{tf}] 共 {len(subdirs)} 个子目录, 孤立 {len(tf_orphans)} 个")

        for sym in tf_orphans:
            full = os.path.join(tf_dir, sym)
            size = get_dir_size_mb(full)
            orphans.append((tf, sym, full, size))

    # 3. 汇总展示
    print("=" * 60)
    if not orphans:
        print("✅ 没有发现孤立币种数据，无需清理")
        return

    total_size = sum(s for _, _, _, s in orphans if s >= 0)
    print(f"🔍 共发现 {len(orphans)} 个孤立目录，合计约 {total_size:.1f} MB\n")

    # 按 timeframe 分组打印
    by_tf = {}
    for tf, sym, _, size in orphans:
        by_tf.setdefault(tf, []).append((sym, size))

    for tf in TIMEFRAMES:
        if tf not in by_tf:
            continue
        items = by_tf[tf]
        print(f"  [{tf}] {len(items)} 个：")
        for sym, size in items:
            print(f"      - {sym:<20}  {size:>8.1f} MB")
        print()

    # 4. 交互确认
    print("=" * 60)
    print("⚠️  以上目录将被永久删除，且不可恢复！")
    answer = input("👉 输入 'yes' 确认删除，其它任意输入取消：").strip().lower()

    if answer != 'yes':
        print("🛑 已取消，未删除任何文件")
        return

    # 5. 执行删除
    print("\n🗑️  开始删除...")
    deleted = 0
    failed = 0
    for tf, sym, full, _ in orphans:
        try:
            shutil.rmtree(full)
            deleted += 1
            print(f"  ✅ [{tf}] {sym}")
        except Exception as e:
            failed += 1
            print(f"  ❌ [{tf}] {sym}  失败: {e}")

    print("=" * 60)
    print(f"🎉 完成：成功删除 {deleted} 个，失败 {failed} 个")


if __name__ == "__main__":
    main()
