#!/usr/bin/env python3
# free signals: https://194-242-56-10.sslip.io/m/gh
"""
================================================================
  BREAK & RETEST STRATEGY — BACKTESTING ENGINE
  Mirror replica of main.py strategy logic
  Controlled via Discord commands

  Features synced with main.py:
  - Choppiness Index filter (CI < threshold)
  - Partial TP: TP1 (50% close) → Breakeven SL → Runner to EMA20
================================================================

Run:  python backtest.py
Then use Discord commands:
  !bt 7            Backtest last 7 days
  !bt 30           Backtest last 30 days
  !bt 7 0.3 1.5    Custom TP=0.3% SL=1.5%
  !bt trades 7     Show individual trade log
  !bt help         Show all commands
"""

import asyncio
import math
import os
import time
from collections import deque
from datetime import datetime, timezone, timedelta
from typing import Optional, List, Dict
from dataclasses import dataclass

import discord
from discord.ext import commands
from pybit.unified_trading import HTTP
from dotenv import load_dotenv

# ════════════════════════════════════════════════════════════════════════════
# CONFIGURATION (mirrors main.py exactly)
# ════════════════════════════════════════════════════════════════════════════

load_dotenv()

BYBIT_API_KEY = os.getenv("BYBIT_API_KEY")
BYBIT_API_SECRET = os.getenv("BYBIT_API_SECRET")
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
DISCORD_USER_ID = int(os.getenv("DISCORD_USER_ID"))

SYMBOL = "BTCUSDT"
TIMEFRAME = "5"        # 5-minute candles
LEVERAGE = 100
MARGIN_PER_TRADE = 10.0  # USDT

# Default strategy parameters (same as main.py)
TP_PERCENT = 0.0025       # 0.25% — TP1 trigger (close 50%)
SL_PERCENT = 0.01         # 1.0%
EMA20_MIN_DISTANCE = 0.002  # 0.2%
CHOP_PERIOD = 14
CHOP_THRESHOLD = 50.0     # CI < 50 = trending

# Realistic Bybit fee schedule
MAKER_FEE = 0.0002    # 0.02% for limit entry
TAKER_FEE = 0.00055   # 0.055% for market TP/SL exit


# ════════════════════════════════════════════════════════════════════════════
# STRATEGY CLASSES — Exact mirrors of main.py
# ════════════════════════════════════════════════════════════════════════════

class RunningEMA:
    """O(1) EMA calculator — identical to main.py"""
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
                self.value = sum(self._warmup_prices) / len(self._warmup_prices)
                self._warmed_up = True
                self._warmup_prices = []
            return self.value
        self.value = (close_price - self.value) * self.multiplier + self.value
        return self.value


class ChoppinessIndex:
    """
    14-period Choppiness Index — O(1) per candle after warmup.
    CI = 100 * LOG10( SUM(ATR(1), N) / (HighestHigh(N) - LowestLow(N)) ) / LOG10(N)
    CI < 50 → Trending | CI > 50 → Choppy
    Exact mirror of main.py.
    """
    def __init__(self, period: int = 14):
        self.period = period
        self.log_period = math.log10(period)
        self._atr1_buffer = deque(maxlen=period)
        self._high_buffer = deque(maxlen=period)
        self._low_buffer = deque(maxlen=period)
        self._prev_close = None
        self.value = None

    def update(self, high: float, low: float, close: float) -> Optional[float]:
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
            self.value = 100.0
            return self.value

        self.value = 100.0 * math.log10(atr_sum / hl_range) / self.log_period
        return self.value


@dataclass
class Trade:
    """Record of a single completed trade"""
    entry_time: str
    exit_time: str
    entry_price: float
    exit_price: float
    qty: float
    pnl_gross: float
    pnl_net: float
    exit_reason: str       # 'TP1_EMA20', 'TP1_BE', 'SL', 'EOD'
    duration_bars: int


class BacktestState:
    """Strategy state — exact mirror of TradingState in main.py"""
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
        self.previous_untouchable = False

        # Running EMAs — O(1) per candle
        self.ema5 = RunningEMA(5)
        self.ema20 = RunningEMA(20)

        # Choppiness Index — filters choppy market entries
        self.chop = ChoppinessIndex(CHOP_PERIOD)

    def reset_pattern(self):
        """Identical to main.py reset_pattern"""
        self.in_confirmation_phase = False
        self.in_entry_phase = False
        self.untouched_low = None
        self.untouched_high = None
        self.confirmation_deadline = None
        self.entry_deadline = None
        self.entry_taken_for_pattern = False


# ════════════════════════════════════════════════════════════════════════════
# HISTORICAL DATA FETCHER — Paginated Bybit klines
# ════════════════════════════════════════════════════════════════════════════

session = HTTP(testnet=False, api_key=BYBIT_API_KEY, api_secret=BYBIT_API_SECRET)


def fetch_historical_candles(start_ts_ms: int, end_ts_ms: int) -> List[Dict]:
    """
    Fetch all candles between start and end timestamps.
    Bybit returns max 1000 per request; this paginates automatically.
    Returns candles in CHRONOLOGICAL order (oldest first).
    """
    all_candles = []
    cursor_end = end_ts_ms

    while cursor_end > start_ts_ms:
        try:
            result = session.get_kline(
                category="linear", symbol=SYMBOL, interval=TIMEFRAME,
                start=start_ts_ms, end=cursor_end, limit=1000
            )
            candle_list = result['result']['list']
            if not candle_list:
                break

            for k in candle_list:
                all_candles.append({
                    'timestamp': int(k[0]),
                    'open': float(k[1]),
                    'high': float(k[2]),
                    'low': float(k[3]),
                    'close': float(k[4]),
                    'volume': float(k[5]),
                })

            oldest_ts = int(candle_list[-1][0])
            if oldest_ts >= cursor_end:
                break
            cursor_end = oldest_ts - 1

            if len(all_candles) % 5000 == 0:
                time.sleep(0.3)

        except Exception as e:
            time.sleep(2)

    # Deduplicate and sort chronologically
    seen = set()
    unique = []
    for c in all_candles:
        if c['timestamp'] not in seen:
            seen.add(c['timestamp'])
            unique.append(c)
    unique.sort(key=lambda x: x['timestamp'])
    return unique


# ════════════════════════════════════════════════════════════════════════════
# BACKTESTING ENGINE — Mirrors process_candle() + manage_active_position()
# ════════════════════════════════════════════════════════════════════════════

def run_backtest(candles: List[Dict], tp_pct: float, sl_pct: float,
                 ema20_dist: float, chop_thresh: float) -> dict:
    """
    Process candle-by-candle through Break & Retest.
    Simulates partial TP → breakeven SL → runner to EMA20.
    Returns dict with trades list and strategy funnel stats.
    """
    state = BacktestState()
    trades: List[Trade] = []

    # Position tracking — supports partial TP sequence
    in_position = False
    entry_price = sl_price = tp1_price = qty = 0.0
    entry_time = ""
    entry_bar = 0
    tp1_done = False       # Has TP1 (50% close) happened?
    sl_at_breakeven = False
    remaining_qty = 0.0
    tp1_pnl_gross = 0.0    # Accumulated PnL from TP1 partial close
    tp1_pnl_net = 0.0

    # Strategy funnel counters
    patterns_detected = 0
    patterns_confirmed = 0
    entries_taken = 0
    filtered_ema20 = 0
    filtered_chop = 0
    confirm_timeouts = 0
    entry_timeouts = 0
    pattern_resets = 0

    for candle in candles:
        ts_str = datetime.fromtimestamp(
            candle['timestamp'] / 1000, tz=timezone.utc
        ).strftime('%Y-%m-%d %H:%M')

        o = candle['open']
        h = candle['high']
        l = candle['low']
        c = candle['close']

        # ── ALWAYS update EMAs and CI ─────────────────────────────────
        state.bar_index += 1
        ema5 = state.ema5.update(c)
        ema20 = state.ema20.update(c)
        chop_val = state.chop.update(h, l, c)

        if ema5 is None or ema20 is None:
            continue

        # ── CHECK OPEN POSITION — Partial TP sequence ─────────────────
        if in_position:
            if not tp1_done:
                # STAGE 1: Before TP1 — check for TP1 trigger and full SL
                hit_tp1 = l <= tp1_price
                hit_sl = h >= sl_price

                if hit_tp1 and hit_sl:
                    # Both hit same candle — open direction decides
                    if o >= entry_price:
                        hit_tp1 = False  # SL first
                    else:
                        hit_sl = False   # TP1 first

                if hit_tp1:
                    # TP1: Close 50% at TP1 price
                    half_qty = qty / 2.0
                    gross_tp1 = (entry_price - tp1_price) * half_qty
                    fee_tp1 = half_qty * tp1_price * TAKER_FEE
                    tp1_pnl_gross = gross_tp1
                    tp1_pnl_net = gross_tp1 - (half_qty * entry_price * MAKER_FEE) - fee_tp1
                    tp1_done = True
                    sl_at_breakeven = True
                    remaining_qty = qty - half_qty
                    # SL now moves to breakeven (entry price)
                    sl_price = entry_price

                elif hit_sl:
                    # Full SL hit before TP1
                    gross = (entry_price - sl_price) * qty
                    fee_entry = qty * entry_price * MAKER_FEE
                    fee_exit = qty * sl_price * TAKER_FEE
                    net = gross - fee_entry - fee_exit
                    trades.append(Trade(
                        entry_time=entry_time, exit_time=ts_str,
                        entry_price=entry_price, exit_price=sl_price,
                        qty=qty, pnl_gross=gross, pnl_net=net,
                        exit_reason='SL',
                        duration_bars=state.bar_index - entry_bar,
                    ))
                    in_position = False

            else:
                # STAGE 2: After TP1 — runner with breakeven SL
                # Check if price rises to EMA20 (runner exit) or hits breakeven SL
                hit_ema20 = h >= ema20  # For short: price rises to EMA20
                hit_be_sl = h >= sl_price  # sl_price is now entry_price (breakeven)

                if hit_ema20 and hit_be_sl:
                    # EMA20 and BE SL could be very close — use EMA20 as exit
                    hit_be_sl = False

                if hit_ema20:
                    # Runner closed at EMA20
                    runner_exit_price = ema20
                    gross_runner = (entry_price - runner_exit_price) * remaining_qty
                    fee_runner = remaining_qty * runner_exit_price * TAKER_FEE
                    net_runner = gross_runner - fee_runner

                    # Total trade PnL = TP1 partial + runner partial
                    total_gross = tp1_pnl_gross + gross_runner
                    total_net = tp1_pnl_net + net_runner

                    trades.append(Trade(
                        entry_time=entry_time, exit_time=ts_str,
                        entry_price=entry_price, exit_price=runner_exit_price,
                        qty=qty, pnl_gross=total_gross, pnl_net=total_net,
                        exit_reason='TP1_EMA20',
                        duration_bars=state.bar_index - entry_bar,
                    ))
                    in_position = False

                elif hit_be_sl:
                    # Breakeven SL hit — runner stopped out at entry price
                    gross_runner = (entry_price - sl_price) * remaining_qty  # ~0
                    fee_runner = remaining_qty * sl_price * TAKER_FEE
                    net_runner = gross_runner - fee_runner

                    total_gross = tp1_pnl_gross + gross_runner
                    total_net = tp1_pnl_net + net_runner

                    trades.append(Trade(
                        entry_time=entry_time, exit_time=ts_str,
                        entry_price=entry_price, exit_price=sl_price,
                        qty=qty, pnl_gross=total_gross, pnl_net=total_net,
                        exit_reason='TP1_BE',
                        duration_bars=state.bar_index - entry_bar,
                    ))
                    in_position = False

            # Reset position tracking vars on close
            if not in_position:
                tp1_done = False
                sl_at_breakeven = False
                remaining_qty = 0.0
                tp1_pnl_gross = 0.0
                tp1_pnl_net = 0.0

        # ── PHASE 1: DETECT UNTOUCHABLE (mirrors main.py) ────────────
        is_untouchable = (o > ema5 and c > ema5 and h > ema5 and l > ema5)

        if is_untouchable:
            if not state.tracking_sequence:
                state.tracking_sequence = True
                state.sequence_highest_high = h
                state.sequence_main_candle_low = l
            else:
                if h > state.sequence_highest_high:
                    state.sequence_highest_high = h
                    state.sequence_main_candle_low = l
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
                patterns_detected += 1

        # ── PHASE 2: CONFIRMATION ─────────────────────────────────────
        if state.in_confirmation_phase and state.confirmation_deadline is not None:
            if c < state.untouched_low:
                state.in_confirmation_phase = False
                state.in_entry_phase = True
                state.entry_deadline = state.bar_index + 6
                patterns_confirmed += 1
            elif state.bar_index > state.confirmation_deadline:
                state.reset_pattern()
                confirm_timeouts += 1

        # ── PHASE 3: ENTRY + EMA20 + CI FILTER ───────────────────────
        if (state.in_entry_phase and state.entry_deadline is not None
                and not state.entry_taken_for_pattern and not in_position):
            candle_touches = l <= state.untouched_low <= h
            if candle_touches:
                pot_entry = state.untouched_low
                dist = abs(pot_entry - ema20) / ema20
                far_enough = dist > ema20_dist
                is_trending = chop_val is not None and chop_val < chop_thresh

                if far_enough and is_trending:
                    # TAKE ENTRY — partial TP sequence
                    entry_price = pot_entry
                    tp1_price = entry_price * (1 - tp_pct)
                    sl_price = entry_price * (1 + sl_pct)
                    qty = (MARGIN_PER_TRADE * LEVERAGE) / entry_price
                    entry_time = ts_str
                    entry_bar = state.bar_index
                    in_position = True
                    tp1_done = False
                    sl_at_breakeven = False
                    remaining_qty = 0.0
                    tp1_pnl_gross = 0.0
                    tp1_pnl_net = 0.0
                    state.entry_taken_for_pattern = True
                    entries_taken += 1
                elif not far_enough:
                    state.entry_taken_for_pattern = True
                    filtered_ema20 += 1
                elif not is_trending:
                    state.entry_taken_for_pattern = True
                    filtered_chop += 1

            if state.bar_index > state.entry_deadline:
                state.in_entry_phase = False
                state.entry_deadline = None
                entry_timeouts += 1

        # ── PATTERN RESET ─────────────────────────────────────────────
        if is_untouchable and not state.previous_untouchable:
            if state.in_confirmation_phase or state.in_entry_phase:
                state.reset_pattern()
                pattern_resets += 1

        state.previous_untouchable = is_untouchable

    # Force-close open position at end of data
    if in_position:
        exit_p = candles[-1]['close']
        if tp1_done:
            # Runner was open — close remaining at last price
            gross_runner = (entry_price - exit_p) * remaining_qty
            fee_runner = remaining_qty * exit_p * TAKER_FEE
            net_runner = gross_runner - fee_runner
            total_gross = tp1_pnl_gross + gross_runner
            total_net = tp1_pnl_net + net_runner
            trades.append(Trade(
                entry_time=entry_time,
                exit_time=datetime.fromtimestamp(
                    candles[-1]['timestamp']/1000, tz=timezone.utc
                ).strftime('%Y-%m-%d %H:%M'),
                entry_price=entry_price, exit_price=exit_p, qty=qty,
                pnl_gross=total_gross, pnl_net=total_net,
                exit_reason='EOD', duration_bars=state.bar_index - entry_bar,
            ))
        else:
            # Full position still open
            gross = (entry_price - exit_p) * qty
            fee_e = qty * entry_price * MAKER_FEE
            fee_x = qty * exit_p * TAKER_FEE
            trades.append(Trade(
                entry_time=entry_time,
                exit_time=datetime.fromtimestamp(
                    candles[-1]['timestamp']/1000, tz=timezone.utc
                ).strftime('%Y-%m-%d %H:%M'),
                entry_price=entry_price, exit_price=exit_p, qty=qty,
                pnl_gross=gross, pnl_net=gross - fee_e - fee_x,
                exit_reason='EOD', duration_bars=state.bar_index - entry_bar,
            ))

    return {
        'trades': trades,
        'funnel': {
            'patterns': patterns_detected,
            'confirmed': patterns_confirmed,
            'entries': entries_taken,
            'filtered_ema20': filtered_ema20,
            'filtered_chop': filtered_chop,
            'confirm_timeout': confirm_timeouts,
            'entry_timeout': entry_timeouts,
            'resets': pattern_resets,
        },
        'candle_count': len(candles),
    }


# ════════════════════════════════════════════════════════════════════════════
# METRICS CALCULATOR
# ════════════════════════════════════════════════════════════════════════════

def calc_metrics(trades: List[Trade], days: int) -> dict:
    """Calculate comprehensive trading metrics"""
    if not trades:
        return None

    wins = [t for t in trades if t.pnl_net > 0]
    losses = [t for t in trades if t.pnl_net <= 0]

    total_gross = sum(t.pnl_gross for t in trades)
    total_net = sum(t.pnl_net for t in trades)
    total_fees = total_gross - total_net

    avg_win = sum(t.pnl_net for t in wins) / len(wins) if wins else 0
    avg_loss = sum(t.pnl_net for t in losses) / len(losses) if losses else 0

    loss_sum = sum(t.pnl_net for t in losses)
    pf = abs(sum(t.pnl_net for t in wins) / loss_sum) if loss_sum != 0 else float('inf')

    # Max drawdown
    cum = peak = max_dd = 0.0
    for t in trades:
        cum += t.pnl_net
        if cum > peak:
            peak = cum
        dd = peak - cum
        if dd > max_dd:
            max_dd = dd

    # Consecutive streaks
    max_cw = max_cl = cur_w = cur_l = 0
    for t in trades:
        if t.pnl_net > 0:
            cur_w += 1; cur_l = 0
            max_cw = max(max_cw, cur_w)
        else:
            cur_l += 1; cur_w = 0
            max_cl = max(max_cl, cur_l)

    wr = len(wins) / len(trades)
    expectancy = (wr * avg_win) + ((1 - wr) * avg_loss)
    avg_dur = sum(t.duration_bars for t in trades) / len(trades)

    # Exit type breakdown
    tp1_ema20_count = sum(1 for t in trades if t.exit_reason == 'TP1_EMA20')
    tp1_be_count = sum(1 for t in trades if t.exit_reason == 'TP1_BE')
    sl_count = sum(1 for t in trades if t.exit_reason == 'SL')
    eod_count = sum(1 for t in trades if t.exit_reason == 'EOD')

    return {
        'total': len(trades), 'per_day': len(trades) / max(days, 1),
        'wins': len(wins), 'losses': len(losses),
        'tp1_ema20': tp1_ema20_count,
        'tp1_be': tp1_be_count,
        'sl_count': sl_count,
        'eod_count': eod_count,
        'win_rate': wr * 100,
        'gross': total_gross, 'net': total_net, 'fees': total_fees,
        'avg_win': avg_win, 'avg_loss': avg_loss,
        'best': max(t.pnl_net for t in trades),
        'worst': min(t.pnl_net for t in trades),
        'pf': pf, 'expectancy': expectancy,
        'max_dd': max_dd, 'max_cw': max_cw, 'max_cl': max_cl,
        'avg_bars': avg_dur, 'avg_min': avg_dur * 5,
    }


# ════════════════════════════════════════════════════════════════════════════
# DISCORD EMBED BUILDERS
# ════════════════════════════════════════════════════════════════════════════

def build_result_embed(metrics: dict, funnel: dict, days: int,
                       tp_pct: float, sl_pct: float, candle_count: int,
                       chop_thresh: float) -> discord.Embed:
    """Build a rich Discord embed with backtest results"""
    m = metrics
    rr = tp_pct / sl_pct
    color = 0x2ecc71 if m['net'] >= 0 else 0xe74c3c

    embed = discord.Embed(
        title=f"Backtest Results  |  {SYMBOL} {TIMEFRAME}m  |  {days}d",
        color=color
    )

    # Config
    embed.add_field(
        name="Config",
        value=(
            f"TP1: `{tp_pct*100:.2f}%` (50% close) | SL: `{sl_pct*100:.1f}%` | R:R `1:{1/rr:.1f}`\n"
            f"Leverage: `{LEVERAGE}x` | Margin: `${MARGIN_PER_TRADE}` | CI: `<{chop_thresh}`\n"
            f"Candles: `{candle_count}` | Exit: TP1→BE SL→EMA20 runner"
        ),
        inline=False
    )

    # Performance
    pnl_emoji = "+" if m['net'] >= 0 else ""
    embed.add_field(
        name="Performance",
        value=(
            f"Net PnL: **`{pnl_emoji}${m['net']:.2f}`**\n"
            f"Gross PnL: `${m['gross']:.2f}`\n"
            f"Fees Paid: `${m['fees']:.2f}`\n"
            f"Max Drawdown: `${m['max_dd']:.2f}`"
        ),
        inline=True
    )

    # Trade Stats
    embed.add_field(
        name="Trade Stats",
        value=(
            f"Total: `{m['total']}` ({m['per_day']:.1f}/day)\n"
            f"Wins: `{m['wins']}` | Losses: `{m['losses']}`\n"
            f"Win Rate: **`{m['win_rate']:.1f}%`**"
        ),
        inline=True
    )

    # Exit Breakdown
    embed.add_field(
        name="Exit Types",
        value=(
            f"TP1+EMA20: `{m['tp1_ema20']}` ✅\n"
            f"TP1+BE SL: `{m['tp1_be']}` 🛡️\n"
            f"Full SL: `{m['sl_count']}` 🔴\n"
            f"End of Data: `{m['eod_count']}`"
        ),
        inline=True
    )

    # Risk Metrics
    pf_str = f"{m['pf']:.2f}" if m['pf'] < 999 else "INF"
    embed.add_field(
        name="Risk Metrics",
        value=(
            f"Profit Factor: `{pf_str}`\n"
            f"Expectancy: `${m['expectancy']:.2f}`/trade\n"
            f"Avg Win: `${m['avg_win']:.2f}`\n"
            f"Avg Loss: `${m['avg_loss']:.2f}`"
        ),
        inline=True
    )

    # Streaks & Timing
    embed.add_field(
        name="Streaks",
        value=(
            f"Best Trade: `${m['best']:.2f}`\n"
            f"Worst Trade: `${m['worst']:.2f}`\n"
            f"Max Win Streak: `{m['max_cw']}`\n"
            f"Max Loss Streak: `{m['max_cl']}`"
        ),
        inline=True
    )

    embed.add_field(
        name="Timing",
        value=(
            f"Avg Duration: `{m['avg_bars']:.1f}` bars (`{m['avg_min']:.0f}` min)"
        ),
        inline=True
    )

    # Strategy Funnel — now includes CI filter stats
    f = funnel
    total_filtered = f['filtered_ema20'] + f['filtered_chop']
    embed.add_field(
        name="Strategy Funnel",
        value=(
            f"Patterns: `{f['patterns']}` → Confirmed: `{f['confirmed']}` "
            f"→ Entries: `{f['entries']}`\n"
            f"Filtered (EMA20): `{f['filtered_ema20']}` | "
            f"Filtered (CI): `{f['filtered_chop']}` | "
            f"Timeouts: `{f['confirm_timeout']+f['entry_timeout']}` | "
            f"Resets: `{f['resets']}`"
        ),
        inline=False
    )

    # Verdict
    if m['win_rate'] >= 60 and m['pf'] >= 1.5:
        verdict = "PROMISING for live testing"
    elif m['win_rate'] >= 45 and m['pf'] >= 1.0:
        verdict = "Marginal - consider tuning TP/SL/CI"
    else:
        verdict = "Needs improvement before live"

    embed.set_footer(text=f"Verdict: {verdict}")

    return embed


def build_trades_embed(trades: List[Trade], days: int, page: int = 0) -> discord.Embed:
    """Build embed showing individual trades (10 per page)"""
    per_page = 10
    total_pages = max(1, (len(trades) + per_page - 1) // per_page)
    page = min(page, total_pages - 1)
    start = page * per_page
    end = min(start + per_page, len(trades))
    page_trades = trades[start:end]

    embed = discord.Embed(
        title=f"Trade Log  |  {days}d  |  Page {page+1}/{total_pages}",
        color=0x3498db
    )

    lines = []
    for i, t in enumerate(page_trades, start + 1):
        emoji = "+" if t.pnl_net > 0 else ""
        lines.append(
            f"`{i:>2}.` **{t.exit_reason}** | "
            f"Entry `${t.entry_price:.0f}` -> Exit `${t.exit_price:.0f}` | "
            f"PnL `{emoji}${t.pnl_net:.2f}` | `{t.duration_bars*5}min`\n"
            f"      {t.entry_time} -> {t.exit_time}"
        )

    embed.description = "\n".join(lines) if lines else "No trades in this range."

    total_pnl = sum(t.pnl_net for t in trades)
    embed.set_footer(text=f"Total: {len(trades)} trades | Net PnL: ${total_pnl:.2f}")
    return embed


def build_help_embed() -> discord.Embed:
    """Build help embed showing all backtest commands"""
    embed = discord.Embed(
        title="Backtest Commands",
        color=0x9b59b6
    )
    cmds = [
        ("`!bt <days>`", "Backtest last N days with default TP/SL"),
        ("`!bt <days> <tp> <sl>`", "Custom TP% and SL% (e.g. `!bt 30 0.3 1.5`)"),
        ("`!bt trades <days>`", "Show individual trade log"),
        ("`!bt trades <days> <page>`", "Trade log page N (e.g. `!bt trades 30 2`)"),
        ("`!bt trades <days> <tp> <sl>`", "Trade log with custom TP/SL"),
        ("`!bt help`", "Show this help message"),
    ]
    for cmd, desc in cmds:
        embed.add_field(name=cmd, value=desc, inline=False)

    embed.add_field(
        name="Defaults",
        value=(
            f"TP1: `{TP_PERCENT*100:.2f}%` (50% close) | SL: `{SL_PERCENT*100:.1f}%` | "
            f"EMA20 Dist: `{EMA20_MIN_DISTANCE*100:.1f}%`\n"
            f"CI Threshold: `<{CHOP_THRESHOLD}` | Leverage: `{LEVERAGE}x` | Margin: `${MARGIN_PER_TRADE}`\n"
            f"Fees: Maker `{MAKER_FEE*100}%` + Taker `{TAKER_FEE*100}%`\n"
            f"Exit: TP1 (50% @ {TP_PERCENT*100:.2f}%) → SL→breakeven → Runner to EMA20"
        ),
        inline=False
    )
    return embed


# ════════════════════════════════════════════════════════════════════════════
# CORE: Run backtest (called from Discord commands)
# ════════════════════════════════════════════════════════════════════════════

async def execute_backtest(days: int, tp_pct: float = TP_PERCENT,
                           sl_pct: float = SL_PERCENT,
                           chop_thresh: float = CHOP_THRESHOLD) -> dict:
    """Fetch data and run backtest in a thread to avoid blocking"""
    now = datetime.now(timezone.utc)
    end_ts = int(now.timestamp() * 1000)
    start_ts = int((now - timedelta(days=days)).timestamp() * 1000)

    # Fetch data in thread (synchronous HTTP)
    candles = await asyncio.to_thread(fetch_historical_candles, start_ts, end_ts)

    if len(candles) < 25:
        return None

    # Run backtest in thread
    result = await asyncio.to_thread(
        run_backtest, candles, tp_pct, sl_pct, EMA20_MIN_DISTANCE, chop_thresh
    )
    return result


# ════════════════════════════════════════════════════════════════════════════
# DISCORD BOT
# ════════════════════════════════════════════════════════════════════════════

intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix="!", intents=intents, help_command=None)


def is_admin(ctx) -> bool:
    return ctx.author.id == DISCORD_USER_ID


@bot.event
async def on_ready():
    print(f"Backtest Bot online as {bot.user}")


@bot.event
async def on_command_error(ctx, error):
    if isinstance(error, commands.CommandNotFound):
        pass  # Silently ignore — main.py handles its own commands
    else:
        await ctx.send(f"Error: {error}")


@bot.command(name="bt")
async def backtest_cmd(ctx, *args):
    """
    Main backtest command. Parses args to determine mode:
      !bt help
      !bt <days>
      !bt <days> <tp> <sl>
      !bt trades <days>
      !bt trades <days> <page>
      !bt trades <days> <tp> <sl>
    """
    if not is_admin(ctx):
        return

    if not args or (len(args) == 1 and args[0].lower() == 'help'):
        await ctx.send(embed=build_help_embed())
        return

    # ── TRADE LOG MODE ──
    if args[0].lower() == 'trades':
        if len(args) < 2:
            await ctx.send("Usage: `!bt trades <days>` or `!bt trades <days> <tp> <sl>`")
            return

        try:
            days = int(args[1])
        except ValueError:
            await ctx.send("Days must be a number. Usage: `!bt trades 7`")
            return

        tp = TP_PERCENT
        sl = SL_PERCENT
        page = 0

        if len(args) == 3:
            # Could be page number or tp
            try:
                val = float(args[2])
                if val < 1:
                    # Likely a TP percentage like 0.3
                    tp = val / 100
                else:
                    # Likely a page number
                    page = int(val) - 1
            except ValueError:
                pass

        if len(args) >= 4:
            try:
                tp = float(args[2]) / 100
                sl = float(args[3]) / 100
            except ValueError:
                await ctx.send("Usage: `!bt trades <days> <tp%> <sl%>`")
                return

        if len(args) == 5:
            try:
                page = int(args[4]) - 1
            except ValueError:
                pass

        if days < 1 or days > 365:
            await ctx.send("Days must be between 1 and 365.")
            return

        msg = await ctx.send(
            f"Fetching {days}d of data and running backtest... (TP1: {tp*100:.2f}% | SL: {sl*100:.1f}%)"
        )

        result = await execute_backtest(days, tp, sl)
        if result is None:
            await msg.edit(content="Not enough data. Try a smaller range.")
            return

        trades = result['trades']
        if not trades:
            await msg.edit(content="No trades generated in this period.")
            return

        embed = build_trades_embed(trades, days, page)
        await msg.edit(content=None, embed=embed)
        return

    # ── RESULTS MODE ──
    try:
        days = int(args[0])
    except ValueError:
        await ctx.send("Usage: `!bt <days>` or `!bt help`")
        return

    if days < 1 or days > 365:
        await ctx.send("Days must be between 1 and 365.")
        return

    tp = TP_PERCENT
    sl = SL_PERCENT

    if len(args) >= 3:
        try:
            tp = float(args[1]) / 100
            sl = float(args[2]) / 100
        except ValueError:
            await ctx.send("Usage: `!bt <days> <tp%> <sl%>` e.g. `!bt 30 0.3 1.5`")
            return

    if len(args) == 2:
        # Only TP provided, keep default SL
        try:
            tp = float(args[1]) / 100
        except ValueError:
            await ctx.send("Usage: `!bt <days> <tp%>` e.g. `!bt 30 0.3`")
            return

    msg = await ctx.send(
        f"Running {days}d backtest... (TP1: {tp*100:.2f}% | SL: {sl*100:.1f}% | CI: <{CHOP_THRESHOLD})"
    )

    result = await execute_backtest(days, tp, sl)
    if result is None:
        await msg.edit(content="Not enough data to backtest. Try fewer days.")
        return

    trades = result['trades']
    metrics = calc_metrics(trades, days)

    if metrics is None:
        await msg.edit(content="No trades generated. Strategy did not trigger in this period.")
        return

    embed = build_result_embed(
        metrics, result['funnel'], days, tp, sl, result['candle_count'], CHOP_THRESHOLD
    )
    await msg.edit(content=None, embed=embed)


# ════════════════════════════════════════════════════════════════════════════
# MAIN
# ════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    print("=" * 55)
    print("  BACKTEST BOT — Discord-controlled backtesting")
    print("  Features: CI filter + Partial TP + Runner to EMA20")
    print("  Commands: !bt help")
    print("=" * 55)
    bot.run(DISCORD_TOKEN)
