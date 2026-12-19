#!/usr/bin/env python3
# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
"""
HYBRID BYBIT SCALPING BOT WITH DISCORD CONTROL
Architecture: Dual async loops (Trading Engine + Discord Bot)
Strategy: Break & Retest Short (Pine Script Port)

Production-hardened: thread-safe execution, auto-restart engine,
safe Discord sends, fill deduplication, orderLinkId idempotency,
API latency monitoring, periodic position sync.
"""

import asyncio
import csv
import json
import logging
import math
import logging.handlers
import os
import signal
import time
import uuid
from datetime import datetime, timezone
from typing import Optional, Dict, List
from collections import deque

import discord
from discord.ext import commands
from pybit.unified_trading import HTTP, WebSocket
from dotenv import load_dotenv

# ════════════════════════════════════════════════════════════════════════════
# LOGGING SETUP
# ════════════════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-7s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.StreamHandler(),
        logging.handlers.RotatingFileHandler(
            'bot.log', encoding='utf-8',
            maxBytes=5 * 1024 * 1024,  # 5 MB per file
            backupCount=2              # Keep bot.log, bot.log.1, bot.log.2
        )
    ]
)
log = logging.getLogger('scalper')

# ════════════════════════════════════════════════════════════════════════════
# CONFIGURATION
# ════════════════════════════════════════════════════════════════════════════

load_dotenv()

# Validate required env vars
_required_env = ['BYBIT_API_KEY', 'BYBIT_API_SECRET', 'DISCORD_TOKEN', 'DISCORD_USER_ID']
for _key in _required_env:
    if not os.getenv(_key):
        log.critical(f'Missing required env var: {_key}. Check your .env file.')
        raise SystemExit(1)

BYBIT_API_KEY = os.getenv("BYBIT_API_KEY")
BYBIT_API_SECRET = os.getenv("BYBIT_API_SECRET")
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
DISCORD_USER_ID = int(os.getenv("DISCORD_USER_ID"))
DISCORD_CHANNEL_NAME = os.getenv("DISCORD_CHANNEL_NAME", "trading")

SYMBOL = "BTCUSDT"
TIMEFRAME = "5"  # 5-minute
LEVERAGE = 100
MARGIN_PER_TRADE = 10.0  # USDT
TP_PERCENT = 0.0025  # 0.25%
SL_PERCENT = 0.01    # 1.0%
EMA20_MIN_DISTANCE = 0.002  # 0.2%
ORDER_TIMEOUT = 5  # seconds
MAX_TRADES_PER_DAY = 20
MAX_CONSECUTIVE_LOSSES = 3
CONSECUTIVE_LOSS_PAUSE = 900  # 15 minutes in seconds
SLIPPAGE_ALERT_THRESHOLD = 0.001  # 0.1% — alert if fill price deviates more
POSITION_AGE_WARNING = 1800  # 30 minutes — warn if position open too long
RECV_WINDOW = 5000  # Bybit recommended recv_window for live trading
POSITION_SYNC_INTERVAL = 5  # Sync position via REST every N loop iterations (5 × 60s = 5 min)
CHOP_PERIOD = 14  # Choppiness Index lookback period
CHOP_THRESHOLD = 50.0  # CI < 50 = trending market (allow entry)

# ════════════════════════════════════════════════════════════════════════════
# GLOBAL STATE
# ════════════════════════════════════════════════════════════════════════════

TRADING_ACTIVE = False
daily_pnl = 0.0
daily_reset_time = datetime.now(timezone.utc).date()
bot_start_time = time.time()
daily_trade_count = 0
consecutive_losses = 0
consecutive_loss_paused_until = 0
order_lock = asyncio.Lock()
last_kline_time = time.time()

# FIX: Guard to prevent duplicate engine launches on Discord reconnect
_engine_started = False

# FIX: Track filled order IDs to deduplicate partial fill counts
_filled_order_ids = deque(maxlen=100)

# FIX: Discord rate limiting
_last_discord_send_time = 0.0
_DISCORD_MIN_INTERVAL = 0.5  # Minimum seconds between Discord messages

# FIX BUG #1: Runner lock + in-progress flags to prevent duplicate TP1/runner closes
_runner_lock = asyncio.Lock()
_tp1_in_progress = False
_runner_close_in_progress = False

# FIX ISSUE #5: Track TP1/runner order IDs for execution handler
_tp1_order_id = None
_runner_order_id = None

class RunningEMA:
    """O(1) EMA calculator — no DataFrame needed after warmup"""
    def __init__(self, period: int):
        self.period = period
        self.multiplier = 2.0 / (period + 1)
        self.value = None
        self._warmup_prices = []
        self._warmed_up = False
    
    def update(self, close_price: float) -> Optional[float]:
        if not self._warmed_up:
            self._warmup_prices.append(close_price)
            if len(self._warmup_prices) >= self.period:
                # Initial EMA = SMA of first `period` prices
                self.value = sum(self._warmup_prices) / len(self._warmup_prices)
                self._warmed_up = True
                self._warmup_prices = []  # Free memory
            return self.value
        # Running EMA formula: EMA = (close - prev_EMA) * multiplier + prev_EMA
        self.value = (close_price - self.value) * self.multiplier + self.value
        return self.value
    
    def reset(self):
        self.value = None
        self._warmup_prices = []
        self._warmed_up = False

class ChoppinessIndex:
    """
    14-period Choppiness Index — O(1) per candle after warmup.
    CI = 100 * LOG10( SUM(ATR(1), N) / (HighestHigh(N) - LowestLow(N)) ) / LOG10(N)
    CI < 50 → Trending | CI > 50 → Choppy
    """
    def __init__(self, period: int = 14):
        self.period = period
        self.log_period = math.log10(period)
        self._atr1_buffer = deque(maxlen=period)  # ATR(1) = abs(high - low) per bar
        self._high_buffer = deque(maxlen=period)
        self._low_buffer = deque(maxlen=period)
        self._prev_close = None
        self.value = None

    def update(self, high: float, low: float, close: float) -> Optional[float]:
        """Feed one completed candle. Returns CI value or None if not enough data."""
        # ATR(1) = True Range = max(H-L, |H-prevC|, |L-prevC|)
        if self._prev_close is not None:
            tr = max(high - low, abs(high - self._prev_close), abs(low - self._prev_close))
        else:
            tr = high - low
        self._prev_close = close

        self._atr1_buffer.append(tr)
        self._high_buffer.append(high)
        self._low_buffer.append(low)

        if len(self._atr1_buffer) < self.period:
            return None

        atr_sum = sum(self._atr1_buffer)
        highest = max(self._high_buffer)
        lowest = min(self._low_buffer)
        hl_range = highest - lowest

        if hl_range <= 0:
            self.value = 100.0  # Flat market → max choppiness
            return self.value

        self.value = 100.0 * math.log10(atr_sum / hl_range) / self.log_period
        return self.value

STATE_FILE = 'bot_state.json'

class TradingState:
    def __init__(self):
        self.tracking_sequence = False
        self.sequence_highest_high = None
        self.sequence_main_candle_low = None
        
        self.untouched_low = None
        self.untouched_high = None
        self.confirmation_deadline = None
        self.entry_deadline = None
        
        self.in_confirmation_phase = False
        self.in_entry_phase = False
        self.entry_taken_for_pattern = False
        
        self.bar_index = 0
        self.candles = deque(maxlen=100)
        self.previous_untouchable = False
        
        self.active_order_id = None
        self.active_position = None
        self.entry_price = None
        self.order_placed_time = None
        self.position_age_warned = False
        
        # Running EMAs — O(1) per candle
        self.ema5 = RunningEMA(5)
        self.ema20 = RunningEMA(20)
        
        # Choppiness Index — filters choppy market entries
        self.chop = ChoppinessIndex(CHOP_PERIOD)
        
        # Partial TP & Runner tracking
        self.tp1_done = False                # Has TP1 (50% close) been executed?
        self.sl_moved_to_breakeven = False   # Has SL been amended to entry price?
        self.original_qty = None             # Full position size at entry
        self.tp1_price = None                # Precomputed TP1 trigger price
        
    def reset_pattern(self):
        self.in_confirmation_phase = False
        self.in_entry_phase = False
        self.untouched_low = None
        self.untouched_high = None
        self.confirmation_deadline = None
        self.entry_deadline = None
        self.entry_taken_for_pattern = False
    
    def reset_position_state(self):
        """Reset all position-tracking fields after a full close."""
        global _tp1_order_id, _runner_order_id
        self.active_position = None
        self.entry_price = None
        self.order_placed_time = None
        self.tp1_done = False
        self.sl_moved_to_breakeven = False
        self.original_qty = None
        self.tp1_price = None
        self.position_age_warned = False
        # Clear TP1/runner order IDs so stale IDs don't match on next trade
        _tp1_order_id = None
        _runner_order_id = None
    
    def save_state(self):
        """Persist strategy state to disk so bot survives crashes"""
        try:
            data = {
                'bar_index': self.bar_index,
                'tracking_sequence': self.tracking_sequence,
                'sequence_highest_high': self.sequence_highest_high,
                'sequence_main_candle_low': self.sequence_main_candle_low,
                'untouched_low': self.untouched_low,
                'untouched_high': self.untouched_high,
                'confirmation_deadline': self.confirmation_deadline,
                'entry_deadline': self.entry_deadline,
                'in_confirmation_phase': self.in_confirmation_phase,
                'in_entry_phase': self.in_entry_phase,
                'entry_taken_for_pattern': self.entry_taken_for_pattern,
                'previous_untouchable': self.previous_untouchable,
                'entry_price': self.entry_price,
                'order_placed_time': self.order_placed_time,
                'ema5_value': self.ema5.value,
                'ema5_warmed_up': self.ema5._warmed_up,
                'ema20_value': self.ema20.value,
                'ema20_warmed_up': self.ema20._warmed_up,
                'tp1_done': self.tp1_done,
                'sl_moved_to_breakeven': self.sl_moved_to_breakeven,
                'original_qty': self.original_qty,
                'tp1_price': self.tp1_price,
                'saved_at': time.time(),
            }
            # Atomic write: write to temp then rename (prevents corruption)
            tmp = STATE_FILE + '.tmp'
            with open(tmp, 'w') as f:
                json.dump(data, f, indent=2)
            os.replace(tmp, STATE_FILE)
        except Exception as e:
            log.error(f'Failed to save state: {e}')
    
    def load_state(self) -> bool:
        """Restore strategy state from disk. Returns True if state was loaded."""
        if not os.path.exists(STATE_FILE):
            return False
        try:
            with open(STATE_FILE, 'r') as f:
                data = json.load(f)
            # Only restore if saved recently (within 2 hours — stale state is dangerous)
            saved_at = data.get('saved_at', 0)
            age_min = (time.time() - saved_at) / 60
            if age_min > 120:
                log.warning(f'⚠️ State file is {age_min:.0f}min old — too stale, starting fresh')
                return False
            self.bar_index = data.get('bar_index', 0)
            self.tracking_sequence = data.get('tracking_sequence', False)
            self.sequence_highest_high = data.get('sequence_highest_high')
            self.sequence_main_candle_low = data.get('sequence_main_candle_low')
            self.untouched_low = data.get('untouched_low')
            self.untouched_high = data.get('untouched_high')
            self.confirmation_deadline = data.get('confirmation_deadline')
            self.entry_deadline = data.get('entry_deadline')
            self.in_confirmation_phase = data.get('in_confirmation_phase', False)
            self.in_entry_phase = data.get('in_entry_phase', False)
            self.entry_taken_for_pattern = data.get('entry_taken_for_pattern', False)
            self.previous_untouchable = data.get('previous_untouchable', False)
            self.entry_price = data.get('entry_price')
            self.order_placed_time = data.get('order_placed_time')
            # Restore partial TP state
            self.tp1_done = data.get('tp1_done', False)
            self.sl_moved_to_breakeven = data.get('sl_moved_to_breakeven', False)
            self.original_qty = data.get('original_qty')
            self.tp1_price = data.get('tp1_price')
            # Restore EMA values directly (skip warmup)
            if data.get('ema5_warmed_up') and data.get('ema5_value') is not None:
                self.ema5.value = data['ema5_value']
                self.ema5._warmed_up = True
                self.ema5._warmup_prices = []
            if data.get('ema20_warmed_up') and data.get('ema20_value') is not None:
                self.ema20.value = data['ema20_value']
                self.ema20._warmed_up = True
                self.ema20._warmup_prices = []
            # Determine current phase for logging
            phase = 'Scanning'
            if self.in_entry_phase:
                phase = f'Entry Phase (target: ${self.untouched_low})'
            elif self.in_confirmation_phase:
                phase = f'Confirmation Phase (untouched: ${self.untouched_low})'
            elif self.tracking_sequence:
                phase = 'Tracking Untouchable Sequence'
            log.info(f'💾 State restored | Phase: {phase} | Bar: {self.bar_index} | Age: {age_min:.0f}min')
            return True
        except Exception as e:
            log.error(f'Failed to load state: {e} — starting fresh')
            return False

state = TradingState()
# FIX: Added recv_window for live trading stability (prevents timestamp-based rejections)
session = HTTP(testnet=False, api_key=BYBIT_API_KEY, api_secret=BYBIT_API_SECRET, recv_window=RECV_WINDOW)

# ════════════════════════════════════════════════════════════════════════════
# UTILITY FUNCTIONS
# ════════════════════════════════════════════════════════════════════════════

def adjust_to_tick_size(value: float, tick_size: float) -> float:
    return round(round(value / tick_size) * tick_size, 8)

def get_instrument_info() -> Dict:
    """Fetch instrument specs with retry on failure"""
    for attempt in range(3):
        try:
            info = session.get_instruments_info(category="linear", symbol=SYMBOL)
            result = info['result']['list'][0]
            return {
                'tick_size': float(result['priceFilter']['tickSize']),
                'qty_step': float(result['lotSizeFilter']['qtyStep']),
                'min_qty': float(result['lotSizeFilter']['minOrderQty']),
            }
        except Exception as e:
            log.error(f'Error fetching instrument info (attempt {attempt+1}/3): {e}')
            if attempt < 2:
                time.sleep(2 ** attempt)
    log.warning('Using fallback instrument info — verify tick sizes!')
    return {'tick_size': 0.5, 'qty_step': 0.001, 'min_qty': 0.001}

INSTRUMENT_INFO = get_instrument_info()

def calculate_quantity(entry_price: float) -> float:
    qty = (MARGIN_PER_TRADE * LEVERAGE) / entry_price
    return adjust_to_tick_size(qty, INSTRUMENT_INFO['qty_step'])

async def reset_daily_pnl_if_needed():
    """Reset daily PnL counter at midnight UTC and send summary"""
    global daily_pnl, daily_reset_time, daily_trade_count, consecutive_losses, _filled_order_ids
    current_date = datetime.now(timezone.utc).date()
    if current_date > daily_reset_time:
        # Send daily summary before reset
        summary = (
            f"📊 **Daily Summary** ({daily_reset_time})\n"
            f"Total PnL: `${daily_pnl:.2f}` | Trades: `{daily_trade_count}`"
        )
        await safe_discord_send(discord_channel_ref, summary)
        daily_pnl = 0.0
        daily_trade_count = 0
        consecutive_losses = 0
        _filled_order_ids.clear()  # Clear fill tracker on daily reset
        daily_reset_time = current_date
        log.info('📅 Daily PnL reset to $0.00')

def log_trade(entry_price, exit_price, pnl, side, qty, duration_s):
    """Append trade to CSV journal"""
    try:
        file_exists = os.path.exists('trades.csv')
        with open('trades.csv', 'a', newline='') as f:
            writer = csv.writer(f)
            if not file_exists:
                writer.writerow(['timestamp', 'symbol', 'side', 'qty', 'entry', 'exit', 'pnl', 'daily_pnl', 'duration_s'])
            writer.writerow([
                datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
                SYMBOL, side, qty, f'{entry_price:.2f}', f'{exit_price:.2f}',
                f'{pnl:.2f}', f'{daily_pnl:.2f}', f'{duration_s:.0f}'
            ])
    except Exception as e:
        log.error(f'Failed to write trade journal: {e}')

async def api_call_with_retry(func, *args, max_retries=3, **kwargs):
    """Execute a synchronous Bybit REST call in a thread with retry + latency monitoring"""
    for attempt in range(max_retries):
        try:
            start_ms = time.monotonic()
            result = await asyncio.to_thread(func, *args, **kwargs)
            elapsed_ms = (time.monotonic() - start_ms) * 1000
            if elapsed_ms > 2000:
                log.warning(f'⚠️ Slow API call: {func.__name__} took {elapsed_ms:.0f}ms')
            return result
        except Exception as e:
            err_str = str(e)
            # Rate limit or temporary error — retry with backoff
            if '10006' in err_str or '429' in err_str or 'too many' in err_str.lower():
                wait_time = (2 ** attempt)
                log.warning(f'Rate limited, retrying in {wait_time}s (attempt {attempt+1}/{max_retries})')
                await asyncio.sleep(wait_time)
            else:
                raise  # Non-rate-limit error, don't retry
    raise Exception(f'API call failed after {max_retries} retries')

async def safe_discord_send(channel, content=None, *, embed=None):
    """
    FIX: All Discord sends go through this wrapper.
    - Catches errors so a Discord outage never kills the trading engine.
    - Rate-limits to prevent hitting Discord's 5 msg / 5 sec limit.
    """
    global _last_discord_send_time
    if channel is None:
        return
    try:
        now = time.time()
        elapsed = now - _last_discord_send_time
        if elapsed < _DISCORD_MIN_INTERVAL:
            await asyncio.sleep(_DISCORD_MIN_INTERVAL - elapsed)
        if embed is not None:
            await channel.send(content=content, embed=embed)
        elif content is not None:
            await channel.send(content)
        _last_discord_send_time = time.time()
    except Exception as e:
        log.warning(f'Discord send failed (non-fatal): {e}')

# ════════════════════════════════════════════════════════════════════════════
# TRADING LOGIC
# ════════════════════════════════════════════════════════════════════════════

async def place_short_order(entry_price: float, discord_channel):
    global state, daily_trade_count
    order_id_to_check = None

    async with order_lock:  # Prevent duplicate orders
        try:
            if state.active_order_id is not None or state.active_position is not None:
                log.warning('Order or position already active, skipping duplicate entry')
                return
            
            qty = calculate_quantity(entry_price)
            entry_price_adj = adjust_to_tick_size(entry_price, INSTRUMENT_INFO['tick_size'])
            sl_price = adjust_to_tick_size(entry_price_adj * (1 + SL_PERCENT), INSTRUMENT_INFO['tick_size'])
            tp1_trigger = adjust_to_tick_size(entry_price_adj * (1 - TP_PERCENT), INSTRUMENT_INFO['tick_size'])
            
            # FIX: Use orderLinkId for idempotent order placement
            order_link_id = f"scalp_{uuid.uuid4().hex[:16]}"
            
            log.info(f'📉 PLACING SHORT | Entry: ${entry_price_adj} | Qty: {qty} | SL: ${sl_price} | TP1 target: ${tp1_trigger}')
            
            # Feature 2: SL only — NO hardcoded TP. TP is managed via partial closes.
            order = await api_call_with_retry(
                session.place_order,
                category="linear",
                symbol=SYMBOL,
                side="Sell",
                orderType="Limit",
                qty=str(qty),
                price=str(entry_price_adj),
                timeInForce="GTC",
                positionIdx=0,
                stopLoss=str(sl_price),
                orderLinkId=order_link_id,
            )
            
            if order['retCode'] == 0:
                order_id = order['result']['orderId']
                state.active_order_id = order_id
                state.entry_price = entry_price_adj
                state.order_placed_time = time.time()
                state.original_qty = qty
                state.tp1_price = tp1_trigger
                state.tp1_done = False
                state.sl_moved_to_breakeven = False
                order_id_to_check = order_id
                log.info(f'✅ Order placed: {order_id} (linkId: {order_link_id})')
                await safe_discord_send(discord_channel,
                    f"🎯 **SHORT ORDER PLACED**\n"
                    f"Entry: `${entry_price_adj}`\n"
                    f"Qty: `{qty}` @ {LEVERAGE}x\n"
                    f"SL: `${sl_price}` | TP1: `${tp1_trigger}` (50% close)\n"
                    f"Runner: remaining 50% → EMA20 exit"
                )
            else:
                ret_msg = order.get('retMsg', 'Unknown error')
                log.error(f'Order failed: {ret_msg} (retCode: {order["retCode"]})')
                await safe_discord_send(discord_channel, f"❌ Order rejected by Bybit: `{ret_msg}`")
        except Exception as e:
            log.error(f'Error placing order: {e}', exc_info=True)

    # FIX: Sleep and cancel-check OUTSIDE the lock so other operations aren't blocked
    if order_id_to_check:
        await asyncio.sleep(ORDER_TIMEOUT)
        await check_and_cancel_order(order_id_to_check, discord_channel)

async def check_and_cancel_order(order_id: str, discord_channel):
    try:
        if state.active_order_id != order_id:
            return
        order_info = await api_call_with_retry(
            session.get_open_orders, category="linear", symbol=SYMBOL, orderId=order_id
        )
        if order_info['result']['list']:
            cancel_result = await api_call_with_retry(
                session.cancel_order, category="linear", symbol=SYMBOL, orderId=order_id
            )
            if cancel_result['retCode'] == 0:
                log.info(f'⏱️ Order {order_id} cancelled (timeout)')
                # FIX ISSUE #11: Reset all runner state on cancel, not just order_id/entry_price
                state.reset_position_state()
                state.active_order_id = None
                await safe_discord_send(discord_channel, f"⚠️ Order cancelled - not filled in {ORDER_TIMEOUT}s")
        else:
            # Order not in open list — was filled
            log.info(f'Order {order_id} no longer open (likely filled)')
            state.active_order_id = None
            await check_position_and_sync(discord_channel)
    except Exception as e:
        log.warning(f'Cancel attempt failed (likely filled): {e}')
        await check_position_and_sync(discord_channel)

async def check_position_and_sync(discord_channel):
    try:
        positions = await api_call_with_retry(
            session.get_positions, category="linear", symbol=SYMBOL
        )
        for pos in positions['result']['list']:
            size = float(pos['size'])
            if size > 0:
                state.active_position = {
                    'side': pos['side'],
                    'size': size,
                    'entry_price': float(pos['avgPrice']),
                    'unrealized_pnl': float(pos['unrealisedPnl']),
                    # Preserve opened_at from previous sync if available
                    'opened_at': (state.active_position or {}).get('opened_at', time.time())
                }
                log.info(f'🔄 Position synced: {state.active_position}')
                return
        state.active_position = None
        state.active_order_id = None
    except Exception as e:
        log.error(f'Error checking position: {e}')

async def close_all_positions(discord_channel):
    try:
        async with _runner_lock:
            positions = await api_call_with_retry(
                session.get_positions, category="linear", symbol=SYMBOL
            )
            for pos in positions['result']['list']:
                size = float(pos['size'])
                if size > 0:
                    side = "Buy" if pos['side'] == "Sell" else "Sell"
                    await api_call_with_retry(
                        session.place_order,
                        category="linear",
                        symbol=SYMBOL,
                        side=side,
                        orderType="Market",
                        qty=str(size),
                        positionIdx=0,
                        reduceOnly=True
                    )
                    log.info(f'🛑 Closed position: {pos["side"]} {size}')
            # FIX ISSUE #4: Reset ALL position state (including TP1/runner fields)
            state.reset_position_state()
            await safe_discord_send(discord_channel, "✅ All positions closed")
    except Exception as e:
        log.error(f'Error closing positions: {e}')

async def cancel_all_orders(discord_channel):
    try:
        # Check if there are open orders first
        open_orders = await api_call_with_retry(
            session.get_open_orders, category="linear", symbol=SYMBOL
        )
        if not open_orders['result']['list']:
            state.active_order_id = None
            return  # No orders to cancel
        result = await api_call_with_retry(
            session.cancel_all_orders, category="linear", symbol=SYMBOL
        )
        if result['retCode'] == 0:
            log.info('🗑️ All orders cancelled')
            state.active_order_id = None
    except Exception as e:
        log.error(f'Error cancelling orders: {e}')

# ════════════════════════════════════════════════════════════════════════════
# PARTIAL TP & RUNNER MANAGEMENT (Feature 2)
# ════════════════════════════════════════════════════════════════════════════

async def execute_partial_tp1():
    """TP1: Close 50% of position at market when price drops 0.25% from entry."""
    global _tp1_order_id
    try:
        if not state.active_position or not state.original_qty:
            return False
        half_qty = adjust_to_tick_size(state.original_qty / 2.0, INSTRUMENT_INFO['qty_step'])
        if half_qty < INSTRUMENT_INFO['min_qty']:
            log.warning(f'⚠️ TP1 half qty {half_qty} below min {INSTRUMENT_INFO["min_qty"]} — closing full position')
            half_qty = state.active_position['size']
        
        link_id = f"tp1_{uuid.uuid4().hex[:12]}"
        log.info(f'🎯 TP1 TRIGGERED | Closing 50% ({half_qty}) at market')
        result = await api_call_with_retry(
            session.place_order,
            category="linear",
            symbol=SYMBOL,
            side="Buy",
            orderType="Market",
            qty=str(half_qty),
            positionIdx=0,
            reduceOnly=True,
            orderLinkId=link_id,
        )
        if result['retCode'] == 0:
            state.tp1_done = True
            # FIX ISSUE #5: Track TP1 order ID for execution handler
            _tp1_order_id = result['result'].get('orderId')
            log.info(f'✅ TP1 executed: closed {half_qty} of {state.original_qty} (orderId: {_tp1_order_id})')
            await safe_discord_send(discord_channel_ref,
                f"🎯 **TP1 HIT — 50% CLOSED**\n"
                f"Closed: `{half_qty}` @ market\n"
                f"Remaining: `{adjust_to_tick_size(state.original_qty - half_qty, INSTRUMENT_INFO['qty_step'])}` → running to EMA20"
            )
            return True
        else:
            log.error(f'TP1 order failed: {result.get("retMsg", "Unknown")}')
            return False
    except Exception as e:
        log.error(f'Error executing TP1: {e}', exc_info=True)
        return False

async def move_sl_to_breakeven():
    """After TP1, amend the position's SL to the entry price (breakeven)."""
    try:
        if not state.entry_price:
            return False
        be_price = adjust_to_tick_size(state.entry_price, INSTRUMENT_INFO['tick_size'])
        log.info(f'🔒 Moving SL to breakeven: ${be_price}')
        result = await api_call_with_retry(
            session.set_trading_stop,
            category="linear",
            symbol=SYMBOL,
            stopLoss=str(be_price),
            positionIdx=0,
        )
        if result['retCode'] == 0:
            state.sl_moved_to_breakeven = True
            log.info(f'✅ SL moved to breakeven: ${be_price}')
            await safe_discord_send(discord_channel_ref,
                f"🔒 **SL → BREAKEVEN** | Stop now at `${be_price}` (entry price)\n"
                f"Runner is risk-free 🛡️"
            )
            return True
        else:
            log.error(f'SL amendment failed: {result.get("retMsg", "Unknown")}')
            return False
    except Exception as e:
        log.error(f'Error moving SL to breakeven: {e}', exc_info=True)
        return False

async def close_runner_at_ema20(current_price: float):
    """Close remaining runner position when price touches EMA20."""
    global _runner_order_id
    try:
        if not state.active_position:
            return False
        remaining_qty = state.active_position['size']
        if remaining_qty <= 0:
            return False
        
        link_id = f"ema20_{uuid.uuid4().hex[:12]}"
        log.info(f'📊 EMA20 EXIT | Closing runner ({remaining_qty}) at market (price: ${current_price:.2f})')
        result = await api_call_with_retry(
            session.place_order,
            category="linear",
            symbol=SYMBOL,
            side="Buy",
            orderType="Market",
            qty=str(remaining_qty),
            positionIdx=0,
            reduceOnly=True,
            orderLinkId=link_id,
        )
        if result['retCode'] == 0:
            # FIX ISSUE #5: Track runner order ID for execution handler
            _runner_order_id = result['result'].get('orderId')
            log.info(f'✅ Runner closed at EMA20 touch: ${current_price:.2f} (orderId: {_runner_order_id})')
            await safe_discord_send(discord_channel_ref,
                f"📊 **EMA20 EXIT — RUNNER CLOSED**\n"
                f"Closed: `{remaining_qty}` @ `${current_price:.2f}`\n"
                f"EMA20: `${state.ema20.value:.2f}`"
            )
            return True
        else:
            log.error(f'Runner close failed: {result.get("retMsg", "Unknown")}')
            return False
    except Exception as e:
        log.error(f'Error closing runner: {e}', exc_info=True)
        return False

async def manage_active_position(live_price: float):
    """
    Called on every live tick (not just confirmed candles).
    Manages the TP1 → Breakeven SL → EMA20 runner sequence.
    
    FIX BUG #1: Uses _runner_lock + in-progress flags to prevent
    duplicate orders when multiple ticks arrive during API call latency.
    """
    global _tp1_in_progress, _runner_close_in_progress
    
    if not state.active_position or not state.entry_price:
        return
    
    # Fast-path check BEFORE acquiring lock (avoids lock contention on every tick)
    if _tp1_in_progress or _runner_close_in_progress:
        return
    
    async with _runner_lock:
        # Double-check after acquiring lock (another coroutine may have just finished)
        if not state.active_position or not state.entry_price:
            return
        
        # TP1: price <= entry * (1 - TP_PERCENT)
        if not state.tp1_done and state.tp1_price is not None and not _tp1_in_progress:
            if live_price <= state.tp1_price:
                _tp1_in_progress = True
                try:
                    success = await execute_partial_tp1()
                    if success:
                        await move_sl_to_breakeven()
                        await check_position_and_sync(discord_channel_ref)
                        state.save_state()
                finally:
                    _tp1_in_progress = False
                return  # Don't check runner on the same tick as TP1
        
        # Runner: After TP1, close remaining position when price touches EMA20
        if state.tp1_done and state.ema20.value is not None and not _runner_close_in_progress:
            ema20_val = state.ema20.value
            if live_price >= ema20_val:
                _runner_close_in_progress = True
                try:
                    success = await close_runner_at_ema20(live_price)
                    if success:
                        state.reset_position_state()
                        state.save_state()
                finally:
                    _runner_close_in_progress = False

# ════════════════════════════════════════════════════════════════════════════
# STRATEGY LOGIC (PINE SCRIPT PORT) — CORE STRATEGY UNCHANGED
# ════════════════════════════════════════════════════════════════════════════

async def process_candle(candle: Dict, discord_channel):
    global state, TRADING_ACTIVE
    
    # ALWAYS update candles and EMAs — even when trading is paused
    # This keeps EMAs accurate so they're correct when trading resumes
    state.candles.append(candle)
    state.bar_index += 1
    close_price_val = float(candle['close'])
    ema5 = state.ema5.update(close_price_val)
    ema20 = state.ema20.update(close_price_val)
    
    # Feature 1: Update Choppiness Index on every confirmed candle
    chop_val = state.chop.update(
        float(candle['high']), float(candle['low']), close_price_val
    )
    
    # Guards — skip strategy logic but EMAs stay current
    if not TRADING_ACTIVE:
        return
    if consecutive_losses >= MAX_CONSECUTIVE_LOSSES and time.time() < consecutive_loss_paused_until:
        return
    if ema5 is None or ema20 is None:
        return
    
    open_price = float(candle['open'])
    close_price = float(candle['close'])
    high_price = float(candle['high'])
    low_price = float(candle['low'])
    
    # PHASE 1: DETECT UNTOUCHABLE CANDLE
    is_untouchable = (open_price > ema5 and close_price > ema5 and 
                     high_price > ema5 and low_price > ema5)
    
    if is_untouchable:
        if not state.tracking_sequence:
            state.tracking_sequence = True
            state.sequence_highest_high = high_price
            state.sequence_main_candle_low = low_price
        else:
            if high_price > state.sequence_highest_high:
                state.sequence_highest_high = high_price
                state.sequence_main_candle_low = low_price
    else:
        if state.tracking_sequence:
            state.untouched_low = state.sequence_main_candle_low
            state.untouched_high = state.sequence_highest_high
            state.confirmation_deadline = state.bar_index + 12
            state.in_confirmation_phase = True
            state.in_entry_phase = False
            state.entry_taken_for_pattern = False
            state.tracking_sequence = False
            state.sequence_highest_high = None
            state.sequence_main_candle_low = None
            log.info(f'🔍 PATTERN DETECTED | Untouched Low: ${state.untouched_low:.2f}')
    
    # PHASE 2: CONFIRMATION
    if state.in_confirmation_phase and state.confirmation_deadline is not None:
        if close_price < state.untouched_low:
            state.in_confirmation_phase = False
            state.in_entry_phase = True
            state.entry_deadline = state.bar_index + 6
            log.info(f'✅ CONFIRMED | Break below ${state.untouched_low:.2f}')
        elif state.bar_index > state.confirmation_deadline:
            state.reset_pattern()
            log.info('⏱️ Confirmation timeout')
    
    # PHASE 3: ENTRY WITH EMA20 + CHOPPINESS INDEX FILTER
    if (state.in_entry_phase and state.entry_deadline is not None and 
        not state.entry_taken_for_pattern and state.active_order_id is None and
        state.active_position is None):
        candle_touches_entry = low_price <= state.untouched_low <= high_price
        if candle_touches_entry:
            entry_price = state.untouched_low
            distance_from_ema20 = abs(entry_price - ema20) / ema20
            far_enough_from_ema20 = distance_from_ema20 > EMA20_MIN_DISTANCE
            # Feature 1: Choppiness Index filter — only enter in trending markets
            is_trending = chop_val is not None and chop_val < CHOP_THRESHOLD
            if far_enough_from_ema20 and is_trending:
                log.info(
                    f'🎯 ENTRY SIGNAL | Price: ${entry_price:.2f} | '
                    f'EMA20 Dist: {distance_from_ema20*100:.2f}% | '
                    f'CI: {chop_val:.1f} (trending)'
                )
                state.entry_taken_for_pattern = True
                await place_short_order(entry_price, discord_channel)
            elif not far_enough_from_ema20:
                log.info(f'🚫 FILTERED | Too close to EMA20 ({distance_from_ema20*100:.2f}%)')
                state.entry_taken_for_pattern = True
            elif not is_trending:
                ci_display = f'{chop_val:.1f}' if chop_val is not None else 'N/A'
                log.info(f'🚫 FILTERED | Choppy market (CI: {ci_display} >= {CHOP_THRESHOLD})')
                state.entry_taken_for_pattern = True
        if state.bar_index > state.entry_deadline:
            state.in_entry_phase = False
            state.entry_deadline = None
            log.info('⏱️ Entry timeout')
    
    # CANCEL OLD PATTERN IF NEW UNTOUCHABLE SEQUENCE STARTS (Pine: isUntouchable and not isUntouchable[1])
    if is_untouchable and not state.previous_untouchable:
        if state.in_confirmation_phase or state.in_entry_phase:
            state.reset_pattern()
            log.info('🔄 Pattern reset (new untouchable sequence started)')
    
    # Track previous candle's untouchable status for next iteration
    state.previous_untouchable = is_untouchable
    
    # Persist state to disk after every candle update
    state.save_state()

# ════════════════════════════════════════════════════════════════════════════
# WEBSOCKET HANDLERS
# ════════════════════════════════════════════════════════════════════════════

discord_channel_ref = None
loop_ref = None  # Reference to the asyncio event loop

def handle_kline(message):
    global last_kline_time
    try:
        data = message['data'][0]
        last_kline_time = time.time()  # Heartbeat: we're receiving data
        
        # Feature 2: Feed EVERY tick into runner management (TP1/EMA20 checks)
        # This runs on unconfirmed ticks for real-time position management
        if loop_ref and state.active_position:
            live_price = float(data['close'])
            asyncio.run_coroutine_threadsafe(manage_active_position(live_price), loop_ref)
        
        if data['confirm']:
            candle = {
                'timestamp': data['start'],
                'open': data['open'],
                'high': data['high'],
                'low': data['low'],
                'close': data['close'],
                'volume': data['volume']
            }
            if loop_ref:
                asyncio.run_coroutine_threadsafe(process_candle(candle, discord_channel_ref), loop_ref)
    except Exception as e:
        log.error(f'Kline handler error: {e}')

def handle_execution(message):
    """
    FIX: Called from pybit's internal thread. We schedule all state mutations
    onto the asyncio event loop via run_coroutine_threadsafe to avoid data races.
    """
    try:
        if loop_ref:
            asyncio.run_coroutine_threadsafe(_process_execution_safe(message), loop_ref)
    except Exception as e:
        log.error(f'Execution handler dispatch error: {e}')

async def _process_execution_safe(message):
    """
    FIX: Process execution data ON the asyncio event loop (thread-safe).
    All global state mutations now happen on a single thread.
    """
    global daily_pnl, consecutive_losses, daily_trade_count, consecutive_loss_paused_until
    try:
        for exec_data in message['data']:
            order_id = exec_data['orderId']
            exec_type = exec_data['execType']
            exec_id = exec_data.get('execId', '')

            if exec_type == 'Trade' and order_id in (state.active_order_id, _tp1_order_id, _runner_order_id):
                fill_price = float(exec_data.get('execPrice', 0))

                # FIX: Deduplicate partial fills — only count trade once per orderId
                if order_id not in _filled_order_ids:
                    _filled_order_ids.append(order_id)
                    daily_trade_count += 1
                    log.info(f'✅ ORDER FILLED | ID: {order_id} | Fill: ${fill_price}')
                else:
                    log.info(f'📊 Partial fill for {order_id} | Fill: ${fill_price} (already counted)')
                
                # Slippage tracking - Direction aware
                if state.entry_price and fill_price > 0:
                    if order_id == state.active_order_id:
                        # Short entry: filled lower is bad
                        expected_price = state.entry_price
                        slippage = (expected_price - fill_price) / expected_price if fill_price < expected_price else 0.0
                    elif order_id == _tp1_order_id:
                        # TP1 exit (buy): filled higher is bad
                        expected_price = state.tp1_price
                        slippage = (fill_price - expected_price) / expected_price if fill_price > expected_price else 0.0
                    elif order_id == _runner_order_id:
                        # Runner exit (buy at EMA20): filled higher is bad
                        expected_price = state.ema20.value
                        slippage = (fill_price - expected_price) / expected_price if fill_price > expected_price else 0.0
                    else:
                        slippage = 0.0
                        expected_price = fill_price

                    if slippage > SLIPPAGE_ALERT_THRESHOLD:
                        log.warning(f'⚠️ SLIPPAGE: {slippage*100:.3f}% | Expected: ${expected_price:.2f} | Got: ${fill_price:.2f}')
                        await safe_discord_send(discord_channel_ref,
                            f"⚠️ **Slippage Alert:** `{slippage*100:.3f}%`\n"
                            f"Expected: `${expected_price:.2f}` | Filled: `${fill_price:.2f}`"
                        )
                    elif slippage > 0:
                        log.info(f'📊 Slippage: {slippage*100:.4f}% (within threshold)')
                
                if order_id == state.active_order_id:
                    state.active_order_id = None
                    state.position_age_warned = False  # Reset for new position
                
                await check_position_and_sync(discord_channel_ref)

            if 'closedPnl' in exec_data and exec_data['closedPnl']:
                pnl = float(exec_data['closedPnl'])
                if pnl != 0:  # Skip zero-PnL events (position opens)
                    daily_pnl += pnl
                    log.info(f'💰 Trade closed | PnL: ${pnl:.2f} | Daily: ${daily_pnl:.2f}')
                    
                    # Log to trade journal
                    exit_price = float(exec_data.get('execPrice', 0))
                    qty = float(exec_data.get('execQty', 0))
                    entry = state.entry_price or 0
                    duration = time.time() - (state.order_placed_time or time.time())
                    log_trade(entry, exit_price, pnl, 'Short', qty, duration)
                    
                    # Sync position to check if it's fully closed or partially closed
                    await check_position_and_sync(discord_channel_ref)
                    
                    if state.active_position and state.active_position['size'] > 0:
                        # Partial close (TP1) — position still open, don't reset
                        log.info(f'📊 Partial close detected | Remaining: {state.active_position["size"]}')
                        emoji = "🟢" if pnl > 0 else "🔴"
                        await safe_discord_send(discord_channel_ref,
                            f"{emoji} **Partial Close** | PnL: `${pnl:.2f}` | "
                            f"Daily: `${daily_pnl:.2f}` | Remaining: `{state.active_position['size']}`"
                        )
                    else:
                        # Full close (SL hit, or runner exited) — reset everything
                        # Track consecutive losses only on full close
                        if pnl < 0:
                            consecutive_losses += 1
                            if consecutive_losses >= MAX_CONSECUTIVE_LOSSES:
                                consecutive_loss_paused_until = time.time() + CONSECUTIVE_LOSS_PAUSE
                                log.warning(f'⏸️ {consecutive_losses} consecutive losses — pausing for {CONSECUTIVE_LOSS_PAUSE//60}min')
                        else:
                            consecutive_losses = 0
                        
                        state.reset_position_state()
                        
                        emoji = "🟢" if pnl > 0 else "🔴"
                        msg = f"{emoji} **Trade Closed** | PnL: `${pnl:.2f}` | Daily: `${daily_pnl:.2f}`"
                        if consecutive_losses >= MAX_CONSECUTIVE_LOSSES:
                            msg += f"\n⏸️ Paused for {CONSECUTIVE_LOSS_PAUSE//60}min ({consecutive_losses} losses in a row)"
                        await safe_discord_send(discord_channel_ref, msg)


    except Exception as e:
        log.error(f'Execution processing error: {e}', exc_info=True)

async def trigger_circuit_breaker():
    global TRADING_ACTIVE
    TRADING_ACTIVE = False
    log.warning(f'🚨 CIRCUIT BREAKER TRIGGERED | Daily PnL: ${daily_pnl:.2f}')
    await safe_discord_send(discord_channel_ref,
        f"🚨 **CIRCUIT BREAKER ACTIVATED**\n"
        f"Daily PnL: `${daily_pnl:.2f}` (Limit: ±${DAILY_PNL_LIMIT})\n"
        f"**Trading STOPPED for today.**"
    )
    await cancel_all_orders(discord_channel_ref)
    await close_all_positions(discord_channel_ref)

async def warmup_choppiness_index():
    """
    FIX ISSUE #2: After state restore, CI buffers are empty (not serialized).
    Fetch last 20 candles from REST to warm up CI without touching EMAs or bar_index.
    """
    try:
        klines = await api_call_with_retry(
            session.get_kline, category="linear", symbol=SYMBOL,
            interval=TIMEFRAME, limit=20
        )
        candle_list = klines['result']['list']
        candle_list.reverse()  # Chronological order
        for k in candle_list:
            state.chop.update(float(k[2]), float(k[3]), float(k[4]))
        ci_display = f'{state.chop.value:.1f}' if state.chop.value is not None else 'still warming'
        log.info(f'📊 CI warmup complete ({len(candle_list)} candles) — CI: {ci_display}')
    except Exception as e:
        log.warning(f'CI warmup failed (non-fatal, will warm up from live data): {e}')

async def preload_historical_candles():
    """Fetch last 100 candles so EMAs are ready immediately on startup"""
    try:
        klines = await api_call_with_retry(
            session.get_kline, category="linear", symbol=SYMBOL,
            interval=TIMEFRAME, limit=100
        )
        candle_list = klines['result']['list']
        # Bybit returns newest first, reverse for chronological
        candle_list.reverse()
        for k in candle_list:
            candle = {
                'timestamp': k[0],
                'open': k[1],
                'high': k[2],
                'low': k[3],
                'close': k[4],
                'volume': k[5]
            }
            state.candles.append(candle)
            state.bar_index += 1
            # Warm up running EMAs and Choppiness Index with historical data
            state.ema5.update(float(k[4]))
            state.ema20.update(float(k[4]))
            state.chop.update(float(k[2]), float(k[3]), float(k[4]))
        ema5_val = state.ema5.value
        ema20_val = state.ema20.value
        chop_val = state.chop.value
        ci_display = f'{chop_val:.1f}' if chop_val is not None else 'warming up'
        log.info(f'📊 Preloaded {len(candle_list)} candles — EMA5: ${ema5_val:.2f} | EMA20: ${ema20_val:.2f} | CI: {ci_display}')
    except Exception as e:
        log.error(f'Failed to preload candles: {e}')

async def sync_existing_position():
    """Check for existing positions on startup to avoid duplicates"""
    try:
        positions = await api_call_with_retry(
            session.get_positions, category="linear", symbol=SYMBOL
        )
        for pos in positions['result']['list']:
            size = float(pos['size'])
            if size > 0:
                state.active_position = {
                    'side': pos['side'],
                    'size': size,
                    'entry_price': float(pos['avgPrice']),
                    'unrealized_pnl': float(pos['unrealisedPnl']),
                    'opened_at': time.time()
                }
                log.warning(f'⚠️ Existing position found on startup: {pos["side"]} {size} @ ${pos["avgPrice"]}')
                await safe_discord_send(discord_channel_ref,
                    f"⚠️ **Existing position detected on startup**\n"
                    f"Side: `{pos['side']}` | Size: `{size}` | Entry: `${pos['avgPrice']}`"
                )
                return
        log.info('✅ No existing positions on startup')
    except Exception as e:
        log.error(f'Error syncing position on startup: {e}')

# ════════════════════════════════════════════════════════════════════════════
# TRADING ENGINE (ASYNC TASK) — WITH AUTO-RESTART
# ════════════════════════════════════════════════════════════════════════════

hourly_heartbeat_counter = 0

async def run_trading_engine():
    """
    FIX: Wrapped in a permanent while-loop with try/except.
    If the engine crashes (e.g., Discord outage during WS reconnect),
    it logs the error, waits 10s, and restarts itself instead of dying silently.
    """
    global discord_channel_ref, last_kline_time, hourly_heartbeat_counter
    
    while True:  # Auto-restart wrapper
        try:
            await _trading_engine_inner()
        except asyncio.CancelledError:
            log.info('Trading engine cancelled (shutdown)')
            break
        except Exception as e:
            log.critical(f'💥 Trading engine crashed: {e}', exc_info=True)
            await safe_discord_send(discord_channel_ref,
                f"💥 **ENGINE CRASHED** — auto-restarting in 10s\nError: `{str(e)[:200]}`"
            )
            await asyncio.sleep(10)
            log.info('🔄 Trading engine restarting...')

async def _trading_engine_inner():
    """The actual trading engine logic, separated for clean restart handling."""
    global discord_channel_ref, last_kline_time, hourly_heartbeat_counter

    log.info('🚀 Starting Trading Engine...')
    
    # FIX: Conditional preload — skip if state was freshly restored (prevents EMA overwrite)
    state_restored = state.load_state()
    if state_restored:
        log.info('💾 State restored from disk — skipping historical preload (EMAs are current)')
        # FIX ISSUE #2: CI buffers aren't serialized, warm them up from REST
        await warmup_choppiness_index()
    else:
        await preload_historical_candles()
    
    await sync_existing_position()
    
    # Public WebSocket for kline (candle) data
    ws_public = WebSocket(testnet=False, channel_type="linear")
    ws_public.kline_stream(interval=int(TIMEFRAME), symbol=SYMBOL, callback=handle_kline)
    log.info(f'📡 Public WebSocket subscribed to {SYMBOL} klines')
    
    # Private WebSocket for execution (order fill) data
    ws_private = WebSocket(testnet=False, channel_type="private", api_key=BYBIT_API_KEY, api_secret=BYBIT_API_SECRET)
    ws_private.execution_stream(callback=handle_execution)
    log.info('🔒 Private WebSocket subscribed to executions')
    
    last_kline_time = time.time()
    WS_STALE_THRESHOLD = 180  # 3 minutes — alert and reconnect if no data
    ws_reconnect_count = 0
    position_sync_counter = 0
    
    try:
        while True:
            await reset_daily_pnl_if_needed()
            
            # WebSocket heartbeat check (every 60s loop, stale after 3min)
            time_since_last = time.time() - last_kline_time
            if time_since_last > WS_STALE_THRESHOLD:
                ws_reconnect_count += 1
                log.warning(f'⚠️ No kline data for {time_since_last:.0f}s — reconnecting WebSockets (attempt #{ws_reconnect_count})')
                await safe_discord_send(discord_channel_ref,
                    f"⚠️ **WebSocket Stale** — No data for `{time_since_last:.0f}s`.\n"
                    f"Reconnecting now... (attempt #{ws_reconnect_count})"
                )
                # FIX: Clean up old WebSockets before creating new ones
                try:
                    ws_public.exit()
                except Exception:
                    pass
                try:
                    ws_private.exit()
                except Exception:
                    pass
                # FIX: Exponential backoff for reconnect (2s, 4s, 8s, max 30s)
                backoff = min(2 ** ws_reconnect_count, 30)
                await asyncio.sleep(backoff)
                ws_public = WebSocket(testnet=False, channel_type="linear")
                ws_public.kline_stream(interval=int(TIMEFRAME), symbol=SYMBOL, callback=handle_kline)
                ws_private = WebSocket(testnet=False, channel_type="private", api_key=BYBIT_API_KEY, api_secret=BYBIT_API_SECRET)
                ws_private.execution_stream(callback=handle_execution)
                last_kline_time = time.time()  # Reset timer
                log.info('📡 WebSockets reconnected')
            else:
                # Reset reconnect counter when receiving data normally
                if ws_reconnect_count > 0 and time_since_last < 60:
                    ws_reconnect_count = 0
            
            # Hourly heartbeat to Discord
            hourly_heartbeat_counter += 1
            if hourly_heartbeat_counter >= 60:  # 60 × 60s = 1 hour
                hourly_heartbeat_counter = 0
                uptime_s = time.time() - bot_start_time
                uptime_h = int(uptime_s // 3600)
                uptime_m = int((uptime_s % 3600) // 60)
                await safe_discord_send(discord_channel_ref,
                    f"🫀 **Heartbeat** | Uptime: `{uptime_h}h{uptime_m}m` | "
                    f"Trades: `{daily_trade_count}` | PnL: `${daily_pnl:.2f}` | "
                    f"{'🟢 Active' if TRADING_ACTIVE else '🔴 Stopped'}"
                )
            
            # FIX: Periodic position sync via REST (catches missed WebSocket messages)
            position_sync_counter += 1
            if position_sync_counter >= POSITION_SYNC_INTERVAL:
                position_sync_counter = 0
                await check_position_and_sync(discord_channel_ref)
            
            # Position age tracking
            if state.active_position and not state.position_age_warned:
                opened_at = state.active_position.get('opened_at', time.time())
                age = time.time() - opened_at
                if age > POSITION_AGE_WARNING:
                    state.position_age_warned = True
                    age_min = int(age // 60)
                    log.warning(f'⏰ Position open for {age_min}min — consider manual review')
                    entry_p = state.active_position.get('entry_price', 0)
                    await safe_discord_send(discord_channel_ref,
                        f"⏰ **Position Age Alert** — Open for `{age_min}min`\n"
                        f"Entry: `${entry_p:.2f}` | Consider checking pnl with `!status`"
                    )
            
            await asyncio.sleep(60)
    finally:
        # Clean up WebSockets when engine stops
        log.info('🔌 Cleaning up WebSocket connections...')
        try:
            ws_public.exit()
        except Exception:
            pass
        try:
            ws_private.exit()
        except Exception:
            pass

# ════════════════════════════════════════════════════════════════════════════
# DISCORD BOT
# ════════════════════════════════════════════════════════════════════════════

intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix="!", intents=intents, help_command=None)

def is_admin(ctx):
    result = ctx.author.id == DISCORD_USER_ID
    if not result:
        log.warning(f'Command rejected: author ID {ctx.author.id} != configured {DISCORD_USER_ID}')
    return result

@bot.event
async def on_ready():
    global discord_channel_ref, loop_ref, _engine_started
    # FIX: Use get_running_loop() instead of deprecated get_event_loop()
    loop_ref = asyncio.get_running_loop()
    log.info(f'✅ Discord Bot logged in as {bot.user}')
    
    # First try to find the configured channel (e.g. #trading)
    for guild in bot.guilds:
        for channel in guild.text_channels:
            if channel.name == DISCORD_CHANNEL_NAME:
                perms = channel.permissions_for(guild.me)
                if perms.send_messages:
                    discord_channel_ref = channel
                    log.info(f'✅ Found configured channel: #{channel.name}')
                    break
        if discord_channel_ref:
            break
    
    # Fallback: if configured channel not found, use first available
    if not discord_channel_ref:
        log.warning(f'Channel \'#{DISCORD_CHANNEL_NAME}\' not found, using fallback...')
        for guild in bot.guilds:
            for channel in guild.text_channels:
                perms = channel.permissions_for(guild.me)
                if perms.send_messages:
                    discord_channel_ref = channel
                    break
            if discord_channel_ref:
                break
    
    # Send startup message to Discord
    if discord_channel_ref:
        embed = discord.Embed(
            title="🚀 Scalping Bot Online",
            description=f"**{SYMBOL}** | {TIMEFRAME}m | {LEVERAGE}x Leverage",
            color=0x00ff00
        )
        embed.add_field(name="Margin/Trade", value=f"${MARGIN_PER_TRADE}", inline=True)
        embed.add_field(name="TP / SL", value=f"{TP_PERCENT*100}% / {SL_PERCENT*100}%", inline=True)
        embed.add_field(name="Status", value="🔴 **Waiting for `!start`**", inline=False)
        embed.set_footer(text=f"Started at {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
        try:
            await discord_channel_ref.send(embed=embed)
            log.info(f'📨 Startup message sent to #{discord_channel_ref.name}')
        except Exception as e:
            log.error(f'Could not send startup message: {e}')
    else:
        log.warning('No text channel with send permission found!')
    
    # FIX: Guard — only launch trading engine ONCE, even if on_ready fires multiple times
    if not _engine_started:
        _engine_started = True
        bot.loop.create_task(run_trading_engine())
        log.info('🔗 Trading Engine launched in background')
    else:
        log.info('🔗 Trading Engine already running (Discord reconnected — skipping re-launch)')

@bot.event
async def on_message(message):
    """Update channel ref to whichever channel the admin talks in"""
    global discord_channel_ref
    if message.author.id == DISCORD_USER_ID and message.guild:
        discord_channel_ref = message.channel
    # Log command attempts for debugging
    if message.content.startswith("!") and not message.author.bot:
        log.info(f'📩 Command received: \'{message.content}\' from {message.author} (ID: {message.author.id}) in #{message.channel.name}')
    await bot.process_commands(message)

@bot.event
async def on_command_error(ctx, error):
    if isinstance(error, commands.CommandNotFound):
        log.warning(f'Unknown command: {ctx.message.content}')
    else:
        log.error(f'Command error: {error}', exc_info=True)

@bot.command(name="start")
async def start_trading(ctx):
    if not is_admin(ctx):
        return
    global TRADING_ACTIVE
    TRADING_ACTIVE = True
    await ctx.send("✅ **Bot Started!** Scanning for Short Setups...")
    log.info('🟢 Trading activated via Discord')

@bot.command(name="stop")
async def stop_trading(ctx):
    if not is_admin(ctx):
        return
    global TRADING_ACTIVE
    TRADING_ACTIVE = False
    await cancel_all_orders(ctx.channel)
    await close_all_positions(ctx.channel)
    await ctx.send("🛑 **STOPPED!** Positions closed. Orders cancelled.")
    log.info('🔴 Trading deactivated via Discord')

@bot.command(name="status")
async def get_status(ctx):
    """Get current bot status"""
    if not is_admin(ctx):
        return
    await check_position_and_sync(ctx.channel)
    embed = discord.Embed(title="📊 Bot Status", color=0x00ff00 if TRADING_ACTIVE else 0xff0000)
    embed.add_field(name="Trading Active", value="🟢 Yes" if TRADING_ACTIVE else "🔴 No", inline=False)
    embed.add_field(name="Daily PnL", value=f"${daily_pnl:.2f}", inline=True)
    embed.add_field(name="Trades Today", value=f"`{daily_trade_count}`", inline=True)
    
    # Choppiness Index
    ci_val = state.chop.value
    if ci_val is not None:
        ci_emoji = "📈" if ci_val < CHOP_THRESHOLD else "📊"
        ci_label = "Trending" if ci_val < CHOP_THRESHOLD else "Choppy"
        embed.add_field(name="Choppiness Index", value=f"{ci_emoji} `{ci_val:.1f}` ({ci_label}, threshold: {CHOP_THRESHOLD})", inline=False)
    else:
        embed.add_field(name="Choppiness Index", value="⏳ Warming up...", inline=False)
    
    if state.active_position:
        pos = state.active_position
        pos_info = (
            f"Side: `{pos['side']}` | Size: `{pos['size']}` | Entry: `${pos['entry_price']:.2f}`\n"
            f"Unrealized PnL: `${pos['unrealized_pnl']:.2f}`"
        )
        # Runner state
        if state.tp1_done:
            if state.sl_moved_to_breakeven:
                pos_info += f"\n🛡️ **Runner Mode** — TP1 done, SL at breakeven"
            else:
                pos_info += f"\n🎯 TP1 done — awaiting SL amendment"
        elif state.tp1_price:
            pos_info += f"\n⏳ TP1 target: `${state.tp1_price:.2f}` (waiting)"
        embed.add_field(name="Active Position", value=pos_info, inline=False)
    else:
        embed.add_field(name="Active Position", value="None", inline=False)
    
    if state.in_confirmation_phase:
        current_state = "⏳ Waiting for Confirmation"
    elif state.in_entry_phase:
        current_state = "🎯 Entry Phase Active"
    elif state.tracking_sequence:
        current_state = "🔍 Tracking Untouchable Sequence"
    else:
        current_state = "👀 Scanning"
    embed.add_field(name="Current State", value=current_state, inline=False)
    
    # EMA values
    ema5_str = f"${state.ema5.value:.2f}" if state.ema5.value else "warming up"
    ema20_str = f"${state.ema20.value:.2f}" if state.ema20.value else "warming up"
    embed.add_field(name="EMA5 / EMA20", value=f"`{ema5_str}` / `{ema20_str}`", inline=False)
    
    embed.set_footer(text=f"Last updated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
    await ctx.send(embed=embed)

@bot.command(name="balance")
async def get_balance(ctx):
    if not is_admin(ctx):
        return
    try:
        balance_info = await api_call_with_retry(
            session.get_wallet_balance, accountType="UNIFIED", coin="USDT"
        )
        usdt_balance = float(balance_info['result']['list'][0]['coin'][0]['walletBalance'])
        await ctx.send(f"💰 **USDT Balance:** `${usdt_balance:.2f}`")
    except Exception as e:
        await ctx.send(f"❌ Error fetching balance: {e}")

@bot.command(name="leverage")
async def set_leverage_cmd(ctx, new_leverage: int = None):
    """Change leverage via Discord: !leverage 50"""
    if not is_admin(ctx):
        return
    global LEVERAGE
    if new_leverage is None:
        await ctx.send(f"⚙️ **Current Leverage:** `{LEVERAGE}x`\nUsage: `!leverage <value>` (e.g. `!leverage 50`)")
        return
    if new_leverage < 1 or new_leverage > 100:
        await ctx.send("❌ Leverage must be between **1x** and **100x**")
        return
    if TRADING_ACTIVE:
        await ctx.send("⚠️ **Stop the bot first** (`!stop`) before changing leverage.")
        return
    try:
        await api_call_with_retry(
            session.set_leverage,
            category="linear",
            symbol=SYMBOL,
            buyLeverage=str(new_leverage),
            sellLeverage=str(new_leverage)
        )
        old_leverage = LEVERAGE
        LEVERAGE = new_leverage
        await ctx.send(f"✅ **Leverage changed:** `{old_leverage}x` → `{new_leverage}x`")
        log.info(f'Leverage changed to {new_leverage}x via Discord')
    except Exception as e:
        if "110043" in str(e) or "leverage not modified" in str(e).lower():
            LEVERAGE = new_leverage
            await ctx.send(f"✅ **Leverage set to** `{new_leverage}x` (already was this value on Bybit)")
        else:
            await ctx.send(f"❌ Failed to set leverage: {e}")

@bot.command(name="amount")
async def set_amount_cmd(ctx, new_amount: float = None):
    """Change margin per trade via Discord: !amount 20"""
    if not is_admin(ctx):
        return
    global MARGIN_PER_TRADE
    if new_amount is None:
        await ctx.send(f"💵 **Current Margin/Trade:** `${MARGIN_PER_TRADE}`\nUsage: `!amount <usdt>` (e.g. `!amount 20`)")
        return
    if new_amount < 1 or new_amount > 1000:
        await ctx.send("❌ Amount must be between **$1** and **$1000** USDT")
        return
    old_amount = MARGIN_PER_TRADE
    MARGIN_PER_TRADE = new_amount
    await ctx.send(f"✅ **Margin/Trade changed:** `${old_amount}` → `${new_amount}`\nNext trade will use `${new_amount}` × `{LEVERAGE}x` = `${new_amount * LEVERAGE}` position size")
    log.info(f'💵 Margin per trade changed to ${new_amount} via Discord')

@bot.command(name="commands")
async def show_commands(ctx):
    """Show all available commands"""
    if not is_admin(ctx):
        return
    embed = discord.Embed(title="📖 Available Commands", color=0x3498db)
    commands_list = [
        ("`!start`", "Start trading"),
        ("`!stop`", "Stop trading, close positions & cancel orders"),
        ("`!status`", "Show bot state, position, CI, and runner phase"),
        ("`!balance`", "Show USDT wallet balance"),
        ("`!pnl`", "Daily PnL breakdown (wins, losses, win rate)"),
        ("`!trades`", "Show last 5 trades from journal"),
        ("`!config`", "Show all current configuration"),
        ("`!leverage <value>`", "Change leverage (1-100x)"),
        ("`!amount <usdt>`", "Change margin per trade ($1-$1000)"),
        ("`!tp <percent>`", "Change TP1 trigger — first 50% close (e.g. `!tp 0.3`)"),
        ("`!sl <percent>`", "Change stop loss (e.g. `!sl 1.5`)"),
        ("`!chop <value>`", "Change CI threshold (e.g. `!chop 45`)"),
        ("`!emadist <percent>`", "Change EMA20 min distance (e.g. `!emadist 0.3`)"),
        ("`!timeout <seconds>`", "Change order fill timeout"),
        ("`!close`", "Close current position (keep bot running)"),
        ("`!cancel`", "Cancel pending order (keep bot running)"),
        ("`!reset`", "Reset consecutive loss pause & daily counters"),
        ("`!uptime`", "Show bot uptime & connection status"),
        ("`!commands`", "Show this help message"),
    ]
    for cmd, desc in commands_list:
        embed.add_field(name=cmd, value=desc, inline=True)
    await ctx.send(embed=embed)

@bot.command(name="trades")
async def show_trades(ctx):
    """Show last 5 trades from CSV journal"""
    if not is_admin(ctx):
        return
    if not os.path.exists('trades.csv'):
        await ctx.send("📋 No trades recorded yet.")
        return
    try:
        with open('trades.csv', 'r') as f:
            reader = list(csv.reader(f))
        if len(reader) <= 1:
            await ctx.send("📋 No trades recorded yet.")
            return
        # reader[0] is header row, skip it
        last_trades = reader[-5:]  # Last 5 trades
        msg = "📋 **Last 5 Trades:**\n```\n"
        for row in last_trades:
            ts = row[0][:16]  # trim seconds
            pnl = row[6]
            side = row[2]
            entry = row[4]
            exit_p = row[5]
            emoji = "🟢" if float(pnl) > 0 else "🔴"
            msg += f"{emoji} {ts} | {side} | Entry: ${entry} | Exit: ${exit_p} | PnL: ${pnl}\n"
        msg += "```"
        await ctx.send(msg)
    except Exception as e:
        await ctx.send(f"❌ Error reading trades: {e}")

@bot.command(name="pnl")
async def show_pnl(ctx):
    """Show daily PnL breakdown"""
    if not is_admin(ctx):
        return
    wins = 0
    losses = 0
    total_win = 0.0
    total_loss = 0.0
    if os.path.exists('trades.csv'):
        try:
            today_str = datetime.now(timezone.utc).strftime('%Y-%m-%d')
            with open('trades.csv', 'r') as f:
                reader = csv.reader(f)
                next(reader)  # skip header
                for row in reader:
                    if row[0].startswith(today_str):
                        pnl = float(row[6])
                        if pnl > 0:
                            wins += 1
                            total_win += pnl
                        elif pnl < 0:
                            losses += 1
                            total_loss += pnl
        except Exception:
            pass
    total_trades = wins + losses
    win_rate = (wins / total_trades * 100) if total_trades > 0 else 0
    embed = discord.Embed(title="📊 Daily PnL Breakdown", color=0x2ecc71 if daily_pnl >= 0 else 0xe74c3c)
    embed.add_field(name="Net PnL", value=f"`${daily_pnl:.2f}`", inline=True)
    embed.add_field(name="Trades Today", value=f"`{daily_trade_count}`", inline=True)
    embed.add_field(name="Win Rate", value=f"`{win_rate:.0f}%`", inline=True)
    embed.add_field(name="Wins", value=f"`{wins}` (+${total_win:.2f})", inline=True)
    embed.add_field(name="Losses", value=f"`{losses}` (-${abs(total_loss):.2f})", inline=True)
    embed.add_field(name="Consec. Losses", value=f"`{consecutive_losses}`", inline=True)
    await ctx.send(embed=embed)

@bot.command(name="reset")
async def reset_counters(ctx):
    """Reset consecutive loss pause and daily counters"""
    if not is_admin(ctx):
        return
    global daily_pnl, consecutive_losses, consecutive_loss_paused_until, daily_trade_count
    if consecutive_losses < MAX_CONSECUTIVE_LOSSES:
        await ctx.send("✅ Nothing to reset — no active pause.")
        return
    daily_pnl = 0.0
    consecutive_losses = 0
    consecutive_loss_paused_until = 0
    daily_trade_count = 0
    _filled_order_ids.clear()
    await ctx.send("🔄 **Counters RESET.** Loss pause cleared, daily PnL and trade count zeroed.\nUse `!start` to resume trading.")
    log.info("Counters manually reset via Discord")

@bot.command(name="config")
async def show_config(ctx):
    """Show all current configuration"""
    if not is_admin(ctx):
        return
    embed = discord.Embed(title="⚙️ Bot Configuration", color=0x9b59b6)
    embed.add_field(name="Symbol", value=f"`{SYMBOL}`", inline=True)
    embed.add_field(name="Timeframe", value=f"`{TIMEFRAME}m`", inline=True)
    embed.add_field(name="Leverage", value=f"`{LEVERAGE}x`", inline=True)
    embed.add_field(name="Margin/Trade", value=f"`${MARGIN_PER_TRADE}`", inline=True)
    embed.add_field(name="Position Size", value=f"`${MARGIN_PER_TRADE * LEVERAGE}`", inline=True)
    embed.add_field(name="Order Timeout", value=f"`{ORDER_TIMEOUT}s`", inline=True)
    embed.add_field(name="TP1 Trigger (50% close)", value=f"`{TP_PERCENT*100:.2f}%`", inline=True)
    embed.add_field(name="Stop Loss", value=f"`{SL_PERCENT*100:.1f}%`", inline=True)
    embed.add_field(name="EMA20 Min Distance", value=f"`>{EMA20_MIN_DISTANCE*100:.1f}%`", inline=True)
    embed.add_field(name="CI Threshold", value=f"`<{CHOP_THRESHOLD}` (trending)", inline=True)
    embed.add_field(name="Max Consec. Loss", value=f"`{MAX_CONSECUTIVE_LOSSES}` (then {CONSECUTIVE_LOSS_PAUSE//60}min pause)", inline=True)
    embed.add_field(name="Exit Strategy", value="TP1 → 50% close → SL→breakeven → Runner to EMA20", inline=False)
    await ctx.send(embed=embed)

@bot.command(name="tp")
async def set_tp(ctx, new_tp: float = None):
    """Change TP1 trigger percentage (first 50% close): !tp 0.3"""
    if not is_admin(ctx):
        return
    global TP_PERCENT
    if new_tp is None:
        await ctx.send(f"🎯 **Current TP1 Trigger:** `{TP_PERCENT*100:.2f}%`\nThis is when 50% of the position is closed.\nUsage: `!tp <percent>` (e.g. `!tp 0.3` for 0.3%)")
        return
    if new_tp <= 0 or new_tp > 10:
        await ctx.send("❌ TP must be between **0.01%** and **10%**")
        return
    old_tp = TP_PERCENT * 100
    TP_PERCENT = new_tp / 100
    await ctx.send(f"✅ **TP1 Trigger changed:** `{old_tp:.2f}%` → `{new_tp:.2f}%`\n(50% of position will close at this drop)")
    log.info(f"TP1 changed to {new_tp}% via Discord")

@bot.command(name="sl")
async def set_sl(ctx, new_sl: float = None):
    """Change stop loss percentage: !sl 1.5"""
    if not is_admin(ctx):
        return
    global SL_PERCENT
    if new_sl is None:
        await ctx.send(f"🛡️ **Current SL:** `{SL_PERCENT*100:.1f}%`\nUsage: `!sl <percent>` (e.g. `!sl 1.5` for 1.5%)")
        return
    if new_sl <= 0 or new_sl > 20:
        await ctx.send("❌ SL must be between **0.01%** and **20%**")
        return
    old_sl = SL_PERCENT * 100
    SL_PERCENT = new_sl / 100
    await ctx.send(f"✅ **Stop Loss changed:** `{old_sl:.1f}%` → `{new_sl:.1f}%`")
    log.info(f"SL changed to {new_sl}% via Discord")

@bot.command(name="timeout")
async def set_timeout(ctx, new_timeout: int = None):
    """Change order fill timeout: !timeout 10"""
    if not is_admin(ctx):
        return
    global ORDER_TIMEOUT
    if new_timeout is None:
        await ctx.send(f"⏱️ **Current Timeout:** `{ORDER_TIMEOUT}s`\nUsage: `!timeout <seconds>` (e.g. `!timeout 10`)")
        return
    if new_timeout < 1 or new_timeout > 60:
        await ctx.send("❌ Timeout must be between **1s** and **60s**")
        return
    old_timeout = ORDER_TIMEOUT
    ORDER_TIMEOUT = new_timeout
    await ctx.send(f"✅ **Order timeout changed:** `{old_timeout}s` → `{new_timeout}s`")
    log.info(f"Order timeout changed to {new_timeout}s via Discord")

@bot.command(name="chop")
async def set_chop(ctx, new_chop: float = None):
    """Change Choppiness Index threshold: !chop 45"""
    if not is_admin(ctx):
        return
    global CHOP_THRESHOLD
    if new_chop is None:
        ci_val = state.chop.value
        ci_str = f"`{ci_val:.1f}`" if ci_val is not None else "warming up"
        await ctx.send(
            f"📊 **Choppiness Index**\n"
            f"Current CI: {ci_str}\n"
            f"Threshold: `{CHOP_THRESHOLD}` (entries only when CI < threshold)\n"
            f"Usage: `!chop <value>` (e.g. `!chop 45`)"
        )
        return
    if new_chop < 20 or new_chop > 80:
        await ctx.send("❌ CI threshold must be between **20** and **80**")
        return
    old = CHOP_THRESHOLD
    CHOP_THRESHOLD = new_chop
    await ctx.send(f"✅ **CI Threshold changed:** `{old}` → `{new_chop}`\nEntries allowed when CI < `{new_chop}`")
    log.info(f"CI threshold changed to {new_chop} via Discord")

@bot.command(name="emadist")
async def set_ema_dist(ctx, new_dist: float = None):
    """Change EMA20 minimum distance filter: !emadist 0.3"""
    if not is_admin(ctx):
        return
    global EMA20_MIN_DISTANCE
    if new_dist is None:
        await ctx.send(
            f"📏 **EMA20 Min Distance:** `{EMA20_MIN_DISTANCE*100:.1f}%`\n"
            f"Entries rejected if price is closer than this to EMA20.\n"
            f"Usage: `!emadist <percent>` (e.g. `!emadist 0.3` for 0.3%)"
        )
        return
    if new_dist < 0 or new_dist > 5:
        await ctx.send("❌ EMA20 distance must be between **0%** and **5%**")
        return
    old = EMA20_MIN_DISTANCE * 100
    EMA20_MIN_DISTANCE = new_dist / 100
    await ctx.send(f"✅ **EMA20 Min Distance changed:** `{old:.1f}%` → `{new_dist:.1f}%`")
    log.info(f"EMA20 min distance changed to {new_dist}% via Discord")


@bot.command(name="close")
async def close_position(ctx):
    """Close current position without stopping the bot"""
    if not is_admin(ctx):
        return
    if not state.active_position:
        await ctx.send("ℹ️ No active position to close.")
        return
    await cancel_all_orders(ctx.channel)
    await close_all_positions(ctx.channel)

@bot.command(name="cancel")
async def cancel_order(ctx):
    """Cancel pending order without stopping the bot"""
    if not is_admin(ctx):
        return
    if not state.active_order_id:
        await ctx.send("ℹ️ No pending order to cancel.")
        return
    await cancel_all_orders(ctx.channel)

@bot.command(name="uptime")
async def show_uptime(ctx):
    """Show bot uptime and connection status"""
    if not is_admin(ctx):
        return
    uptime_s = time.time() - bot_start_time
    days = int(uptime_s // 86400)
    hours = int((uptime_s % 86400) // 3600)
    mins = int((uptime_s % 3600) // 60)
    
    time_since_data = time.time() - last_kline_time
    ws_status = "🟢 Connected" if time_since_data < int(TIMEFRAME) * 60 * 2 else f"🟡 Last data {time_since_data:.0f}s ago"
    
    embed = discord.Embed(title="⏰ Uptime & Status", color=0x1abc9c)
    embed.add_field(name="Uptime", value=f"`{days}d {hours}h {mins}m`", inline=True)
    embed.add_field(name="WebSocket", value=ws_status, inline=True)
    embed.add_field(name="Trading", value="🟢 Active" if TRADING_ACTIVE else "🔴 Stopped", inline=True)
    embed.add_field(name="Candles Loaded", value=f"`{len(state.candles)}`", inline=True)
    embed.add_field(name="Trades Today", value=f"`{daily_trade_count}`", inline=True)
    embed.add_field(name="Daily PnL", value=f"`${daily_pnl:.2f}`", inline=True)
    await ctx.send(embed=embed)

# ════════════════════════════════════════════════════════════════════════════
# MAIN ENTRY POINT
# ════════════════════════════════════════════════════════════════════════════

async def graceful_shutdown():
    """Clean up positions and orders before exit"""
    global TRADING_ACTIVE
    log.info('🛑 Shutting down gracefully...')
    TRADING_ACTIVE = False
    state.save_state()  # Preserve strategy phase for restart
    try:
        await cancel_all_orders(discord_channel_ref)
        await close_all_positions(discord_channel_ref)
        await safe_discord_send(discord_channel_ref, "🛑 **Bot shutting down** — all positions closed.")
    except Exception as e:
        log.error(f'Shutdown cleanup error: {e}')
    finally:
        await bot.close()

async def main():
    """Launch Discord bot (which will launch trading engine)"""
    try:
        # Set leverage (handle error if already set)
        try:
            await api_call_with_retry(
                session.set_leverage,
                category="linear",
                symbol=SYMBOL,
                buyLeverage=str(LEVERAGE),
                sellLeverage=str(LEVERAGE)
            )
            log.info(f'⚙️ Leverage set to {LEVERAGE}x')
        except Exception as e:
            if "110043" in str(e) or "leverage not modified" in str(e).lower():
                log.info(f'✅ Leverage already set to {LEVERAGE}x (no change needed)')
            else:
                log.warning(f'Leverage setting warning: {e}')
        
        # FIX: Register graceful shutdown — Windows-compatible
        loop = asyncio.get_running_loop()
        try:
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(sig, lambda: asyncio.create_task(graceful_shutdown()))
        except NotImplementedError:
            # Windows doesn't support add_signal_handler — use KeyboardInterrupt instead
            log.info('Signal handlers not supported on Windows — using KeyboardInterrupt fallback')
        
        # Start Discord bot
        await bot.start(DISCORD_TOKEN)
        
    except KeyboardInterrupt:
        await graceful_shutdown()
    except Exception as e:
        log.critical(f'Fatal error: {e}', exc_info=True)

if __name__ == "__main__":
    log.info('╔═══════════════════════════════════════════════════════════════╗')
    log.info('║         BYBIT SCALPING BOT - DISCORD CONTROLLED               ║')
    log.info('║        Break & Retest Strategy (Production Build)             ║')
    log.info('╚═══════════════════════════════════════════════════════════════╝')
    
    asyncio.run(main())