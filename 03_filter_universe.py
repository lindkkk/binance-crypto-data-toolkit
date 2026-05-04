import pandas as pd
import os

# ================= 核心配置区 =================
INPUT_FILE = "binance_usdt_rank.csv"
OUTPUT_FILE = "target_universe_final.csv"

# 1. 基础门槛
MIN_DAYS_COUNT = 200

# 1.5 上市时间门槛 (UTC+8 日期字符串)
# 仅保留首根日线日期早于该值的币种 (空值视为远古币种，直接放行)
LISTED_BEFORE = "2025-01-01"

# 2. 锁定流动性头部
TOP_N_LIQUIDITY = 120

# ================= 黑名单定义 (严防死守) =================

# [层级 1] 技术性垃圾 (稳定币/影子币/锚定币)
BLACKLIST_TECH = [
    'USDCUSDT', 'FDUSDUSDT', 'USDEUSDT', 'EURUSDT', 'EURIUSDT', 
    'BFUSDUSDT', 'SUSDT', 'CUSDT', 'AUSDT', 'XUSDUSDT', 'USD1USDT',
    'WBTCUSDT', 'WBETHUSDT', 'BNSOLUSDT', 'PAXGUSDT',
    'TUSDUSDT', 'USDPUSDT', 'AEURUSDT', 'DAIUSDT', 'PYUSDUSDT',
    'WUSDT'
    
]

# [层级 2] 另类资产 (铭文/粉丝币/政治币/彩票)
BLACKLIST_ALTERNATIVE = [
    # 铭文 (BRC20)
    '1000SATSUSDT', 'ORDIUSDT', 
    # 政治与强庄
    'TRUMPUSDT', 'MUBARAKUSDT',
    # 粉丝代币
    'ALPINEUSDT', 'ASRUSDT', 'OGUSDT', 'ATMUSDT', 'JUVUSDT', 
    'PSGUSDT', 'BARUSDT', 'CITYUSDT', 'SANTOSUSDT', 'LAZIOUSDT', 'PORTOUSDT',
    # 博彩
    'FUNUSDT'
]

# [层级 3] GameFi & 元宇宙 & 娱乐应用 (你刚要求的)
# 这些属于应用层/娱乐层，非基础设施，剔除以保持策略纯度
BLACKLIST_GAMEFI = [
    # 你指定的
    'GALAUSDT', 'MAGICUSDT', 'SANDUSDT', 'NOTUSDT', 'ANIMEUSDT',
    # 同板块必须连坐的 (既然删了SAND, MANA和AXS也留不得)
    'MANAUSDT', 'AXSUSDT', 'GMTUSDT', 'PIXELUSDT', 'PORTALUSDT', 
    'YGGUSDT', 'ILVUSDT', 'ALICEUSDT', 'VOXELUSDT', 'HIGHUSDT', 
    'BNXUSDT', 'DARUSDT', 'SLPUSDT',
    'APEUSDT','BEAMXUSDT','XAIUSDT'
]

# [层级 4] 新晋/纯情绪 Meme (保留老牌四大金刚)
BLACKLIST_MEME_NEW = [
    # 你的指定 + 市场热门土狗
    'PENGUUSDT', 'PNUTUSDT', 'NEIROUSDT', 'MEMEUSDT', 
    'BOMEUSDT', 'BANANAS31USDT', 'BROCCOLI714USDT', 
    'DOGSUSDT', 'TURBOUSDT', 'PUMPUSDT', 'AIXBTUSDT', 'THEUSDT',
    'WIFUSDT', 'BONKUSDT', 'POPCATUSDT', 'MYROUSDT', 'MEWUSDT',
    '1MBABYDOGEUSDT', 'BABYUSDT', 'PEOPLEUSDT', 
    'ACTUSDT', 'GOATUSDT', 'MOODENGUSDT', 'HIPPOUSDT', 'LUCEUSDT',
    'CATIUSDT', 'HMSTRUSDT', 
    '1000CATUSDT', '1000RATSUSDT', '1000CHEEMSUSDT'
]

# 合并所有黑名单
FULL_BLACKLIST = list(set(BLACKLIST_TECH + BLACKLIST_ALTERNATIVE + BLACKLIST_GAMEFI + BLACKLIST_MEME_NEW))

# ================= 白名单 (强制保留，覆盖一切筛选) =================
# 这些币即使历史长度不够/上市时间晚/在黑名单/不在 Top200，也强制留下
WHITELIST = [
    'ASTERUSDT', 'XPLUSDT', 'WLFIUSDT',
]

# ============================================

def main():
    current_dir = os.getcwd()
    input_path = os.path.join(current_dir, INPUT_FILE)
    output_path = os.path.join(current_dir, OUTPUT_FILE)

    if not os.path.exists(input_path):
        print(f"❌ 未找到 {INPUT_FILE}")
        return

    print(f"📖 读取原始清单...")
    df = pd.read_csv(input_path)
    print(f"📊 原始数量: {len(df)}")

    # --- Step 1: 基础门槛 ---
    df_clean = df[df['days_count'] >= MIN_DAYS_COUNT]
    print(f"1️⃣  剔除次新币 (<{MIN_DAYS_COUNT}天): 剩余 {len(df_clean)}")

    # --- Step 1.5: 上市时间门槛 ---
    # 仅当 02 号脚本生成的 CSV 含 first_kline_date 列时启用
    # 空值 (NaN) 视为远古币种 (如 ETCUSDT)，直接放行；只剔除明确晚于阈值上市的
    if 'first_kline_date' in df_clean.columns:
        before_count = len(df_clean)
        nan_count = df_clean['first_kline_date'].isna().sum()
        df_clean = df_clean[
            df_clean['first_kline_date'].isna() |
            (df_clean['first_kline_date'] < LISTED_BEFORE)
        ]
        print(f"1️⃣b 剔除 {LISTED_BEFORE} 后上市的: 剩余 {len(df_clean)} "
              f"(踢出 {before_count - len(df_clean)}; 其中 {nan_count} 个空值视为远古币放行)")
    else:
        print("⚠️  CSV 中无 first_kline_date 列，跳过上市时间筛选 (请重新运行 02 号脚本)")

    # --- Step 2: 锁定流动性 Top 200 ---
    # 先圈定主力战场，再清洗战场
    df_top200 = df_clean.sort_values(by='avg_daily_volume', ascending=False).head(TOP_N_LIQUIDITY)
    df_top200 = df_top200.reset_index(drop=True)
    print(f"2️⃣  锁定流动性 Top {TOP_N_LIQUIDITY}: 选定候选池")

    # --- Step 3: 深度清洗 ---
    df_final = df_top200[~df_top200['symbol'].isin(FULL_BLACKLIST)]
    
    removed_count = len(df_top200) - len(df_final)
    
    print(f"3️⃣  执行黑名单剔除: 踢出 {removed_count} 个")
    print(f"    (剔除了: 稳定币、粉丝币、GameFi/元宇宙、新Meme)")
    print(f"    (保留了: L1/L2/DeFi/Infra + 四大老牌Meme)")

    # --- Step 3.5: 白名单强制保留 ---
    # 白名单中的币，绕过所有前置筛选 (历史长度/上市时间/Top200/黑名单)，强制纳入
    if WHITELIST:
        missing = [s for s in WHITELIST if s not in df['symbol'].values]
        if missing:
            print(f"⚠️  白名单中以下币种在原始 CSV 里不存在: {missing}")

        rescued = df[df['symbol'].isin(WHITELIST) & ~df['symbol'].isin(df_final['symbol'])]
        if not rescued.empty:
            df_final = pd.concat([df_final, rescued], ignore_index=True)
            # 重新按成交额排序，保持榜单整齐
            df_final = df_final.sort_values(by='avg_daily_volume', ascending=False).reset_index(drop=True)
            print(f"3️⃣b 白名单强制保留: 追加 {len(rescued)} 个 ({rescued['symbol'].tolist()})")
        else:
            print(f"3️⃣b 白名单全部已在筛选后的清单中，无需追加")

    # --- Step 4: 保存 ---
    df_final.to_csv(output_path, index=False, encoding='utf-8-sig')

    print("-" * 30)
    print(f"✅ 筛选完成！")
    print(f"💾 最终清单: {output_path}")
    print(f"🏆 最终标的: {len(df_final)} 个")
    
    # 打印预览
    print("\n👀 头部标的 (Top 10):")
    print(df_final[['symbol', 'avg_daily_volume']].head(10).to_string(index=False))
    
    # 打印被剔除的样本（确认一下刚才的要求是否生效）
    removed_df = df_top200[df_top200['symbol'].isin(FULL_BLACKLIST)]
    print("\n🗑️  被剔除的样本 (部分):")
    print(removed_df['symbol'].head(10).tolist())

if __name__ == "__main__":
    main()