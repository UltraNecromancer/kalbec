#!/bin/bash
# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
# ================================================================
#  ONE-COMMAND SERVER SETUP — Run this on a fresh EC2 instance
# ================================================================
#
#  WHAT THIS DOES (step by step):
#    1. Updates the system packages
#    2. Installs Python 3.11
#    3. Creates a virtual environment (isolated Python)
#    4. Installs your bot's dependencies
#    5. Installs the systemd service (auto-restart)
#    6. Starts the bot
#
#  USAGE:
#    chmod +x deploy/setup.sh
#    sudo ./deploy/setup.sh
#
# ================================================================

set -e  # Stop immediately if any command fails

echo "═══════════════════════════════════════════════════"
echo "  SCALPING BOT — AWS Server Setup"
echo "═══════════════════════════════════════════════════"

# ── 1. SYSTEM UPDATE ─────────────────────────────────
echo ""
echo "📦 [1/6] Updating system packages..."
apt-get update -y && apt-get upgrade -y

# ── 2. INSTALL PYTHON TOOLS ──────────────────────────
# Ubuntu 24.04 already has Python 3.12 installed!
# We just need python3-venv (to create virtual envs) and pip
echo ""
echo "🐍 [2/6] Installing Python tools..."
apt-get install -y python3-venv python3-pip

# ── 3. CREATE VIRTUAL ENVIRONMENT ────────────────────
echo ""
echo "🔧 [3/6] Creating virtual environment..."
BOT_DIR="/home/ubuntu/scalping-bot"

# Create venv if it doesn't exist
if [ ! -d "$BOT_DIR/venv" ]; then
    python3 -m venv "$BOT_DIR/venv"
    echo "   ✅ Virtual environment created"
else
    echo "   ✅ Virtual environment already exists"
fi

# ── 4. INSTALL DEPENDENCIES ──────────────────────────
echo ""
echo "📥 [4/6] Installing Python dependencies..."
"$BOT_DIR/venv/bin/pip" install --upgrade pip
"$BOT_DIR/venv/bin/pip" install -r "$BOT_DIR/requirements.txt"
echo "   ✅ Dependencies installed"

# ── 5. INSTALL SYSTEMD SERVICES ──────────────────────
echo ""
echo "⚙️ [5/6] Installing systemd services..."
cp "$BOT_DIR/deploy/scalping-bot.service" /etc/systemd/system/
cp "$BOT_DIR/deploy/backtest-bot.service" /etc/systemd/system/
systemctl daemon-reload
systemctl enable scalping-bot
systemctl enable backtest-bot
echo "   ✅ Services installed and enabled (auto-start on boot)"

# ── 6. SET PERMISSIONS & START ───────────────────────
echo ""
echo "🚀 [6/6] Setting permissions and starting bots..."
chown -R ubuntu:ubuntu "$BOT_DIR"
systemctl restart scalping-bot
systemctl restart backtest-bot

# Wait a moment then check status
sleep 3
echo ""
echo "═══════════════════════════════════════════════════"
if systemctl is-active --quiet scalping-bot; then
    echo "  ✅ TRADING BOT IS RUNNING!"
else
    echo "  ❌ TRADING BOT FAILED TO START — check logs:"
    echo "     sudo journalctl -u scalping-bot -n 30"
fi

if systemctl is-active --quiet backtest-bot; then
    echo "  ✅ BACKTEST BOT IS RUNNING!"
else
    echo "  ❌ BACKTEST BOT FAILED TO START — check logs:"
    echo "     sudo journalctl -u backtest-bot -n 30"
fi
echo ""
echo "  Useful commands:"
echo "    sudo systemctl status scalping-bot       # trading bot status"
echo "    sudo systemctl status backtest-bot       # backtest bot status"
echo "    sudo journalctl -u scalping-bot -f       # live trading logs"
echo "    sudo journalctl -u backtest-bot -f       # live backtest logs"
echo "═══════════════════════════════════════════════════"
