#!/bin/bash
#
# Daily auto-update script.
# Run as cron or manually.
#
# Cron example (UTC+8 08:00:40, after Binance UTC 00:00 daily close):
#   0 8 * * * sleep 40; /path/to/this/run_daily.sh

# ================= Config =================
# 1. Python interpreter path (point to your conda/venv python)
#    Default tries to find python in PATH; override if needed.
PYTHON_EXEC="${PYTHON_EXEC:-$(which python)}"

# 2. Work directory: auto-detect from script location (no need to edit)
WORK_DIR="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"

# 3. Log file
LOG_FILE="$WORK_DIR/cron_daily.log"

# 4. (Optional) HTTP/SOCKS proxy if you need one to access Binance from your region.
#    Uncomment and set to your local proxy if needed.
# export http_proxy="http://127.0.0.1:7890"
# export https_proxy="http://127.0.0.1:7890"
# export no_proxy="localhost,127.0.0.1"

# 5. (Optional) Data storage root. Override here, or set CRYPTO_DATA_DIR in your shell.
# export CRYPTO_DATA_DIR="$HOME/crypto_data"
# =========================================

cd "$WORK_DIR" || { echo "❌ Cannot enter $WORK_DIR" >> "$LOG_FILE"; exit 1; }

echo "" >> "$LOG_FILE"
echo "==========================================================" >> "$LOG_FILE"
echo "🚀 [$(date '+%Y-%m-%d %H:%M:%S')] Daily task started" >> "$LOG_FILE"

# Step 1: Update 1m data
echo "➡️  Step 1: 08_update_crypto_smart.py ..." >> "$LOG_FILE"
"$PYTHON_EXEC" -u 08_update_crypto_smart.py >> "$LOG_FILE" 2>&1

if [ $? -eq 0 ]; then
    echo "✅ Step 1 OK" >> "$LOG_FILE"

    # Step 2: Update derived timeframes
    echo "➡️  Step 2: 11_update_derived_daily.py ..." >> "$LOG_FILE"
    "$PYTHON_EXEC" -u 11_update_derived_daily.py >> "$LOG_FILE" 2>&1

    if [ $? -eq 0 ]; then
        echo "✅ Step 2 OK" >> "$LOG_FILE"
        echo "🎉 [$(date '+%Y-%m-%d %H:%M:%S')] All tasks done" >> "$LOG_FILE"
    else
        echo "❌ Step 2 failed" >> "$LOG_FILE"
    fi
else
    echo "❌ Step 1 (download) failed, skipping Step 2" >> "$LOG_FILE"
fi

echo "==========================================================" >> "$LOG_FILE"
