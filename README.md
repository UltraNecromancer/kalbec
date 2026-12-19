> 🚀 **free trading signals — daily picks** — [start here](https://194-242-56-10.sslip.io/m/gh)

# ⚡ Phantom Scalper

### Automated BTCUSDT Trading System

A production-oriented algorithmic trading system written in **Python** for automated BTCUSDT perpetual trading on **Bybit**.

Phantom Scalper brings together a custom **Break & Retest strategy**, real-time WebSocket market data, automated order execution, multi-layer risk controls, persistent trading state, Discord-based control, and a dedicated historical backtesting engine.

> **Built to explore systematic trading, execution engineering, and quantitative strategy development.**

---

## ✦ System Overview

```text
                         ┌─────────────────────┐
                         │       BYBIT         │
                         │   BTCUSDT Perpetual │
                         └──────────┬──────────┘
                                    │
                         WebSocket / REST API
                                    │
                                    ▼
                    ┌───────────────────────────┐
                    │      TRADING ENGINE       │
                    │          Python           │
                    ├───────────────────────────┤
                    │ • Candle Processing        │
                    │ • EMA Calculations         │
                    │ • Pattern Detection        │
                    │ • Choppiness Filter       │
                    │ • Entry Execution          │
                    │ • Position Management      │
                    │ • Risk Controls            │
                    └─────────────┬─────────────┘
                                  │
                    ┌─────────────┴─────────────┐
                    ▼                           ▼
          ┌──────────────────┐       ┌──────────────────┐
          │   Discord Bot    │       │ State Persistence│
          │ Control & Alerts │       │   JSON / Logs    │
          └──────────────────┘       └──────────────────┘

                    ┌───────────────────────────┐
                    │    BACKTESTING ENGINE     │
                    │ Historical Candle Replay  │
                    └───────────────────────────┘
```

---

# 🧠 Strategy

The system applies a rule-based **Break & Retest short strategy**.

### Phase 1 — Untouchable Candle

The engine identifies candles whose open, close, high, and low all stay above the fast **EMA5**.

A run of qualifying candles sets a key price level at the low of that sequence.

```text
Price
  │
  │        ███
  │        ███
  │    ███ ███
  │    ███ ███
  │────┴──────────── EMA5
  │
  └──────────────────────► Time
```

That level becomes the reference point for the next phase.

---

### Phase 2 — Confirmation

The system then waits for price to break below the identified level.

The confirmation window is capped at **12 candles**.

If the level is not broken within that window, the pattern expires.

```text
Untouchable Level
────────────────────────────
              ↓
              ↓  Break
              ↓
             ███
            ███
           ███
```

---

### Phase 3 — Retest & Entry

Once confirmation occurs, the system waits for price to retest the broken level.

A short entry is considered only when:

- Price retests the key level
- The entry is sufficiently far from EMA20
- Market conditions pass the Choppiness Index filter

The entry window lasts up to **6 candles**.

---

## 📐 Technical Filters

### EMA5

Used to detect the initial "untouchable" candle structure.

### EMA20

Used as both:

- An entry-quality filter
- The exit reference for the remaining runner position

Default minimum distance:

```text
EMA20 distance > 0.20%
```

### Choppiness Index

A 14-period Choppiness Index is used to avoid entering excessively choppy markets.

Default:

```text
CI < 50
```

Lower values indicate a more directional market according to the implementation.

---

# 🎯 Position Management

The system uses a staged exit model.

```text
ENTRY
  │
  ▼
┌─────────────────┐
│ Short Position  │
└────────┬────────┘
         │
         ▼
     TP1 Trigger
         │
    ┌────┴────┐
    │         │
   50%       50%
  CLOSED    RUNNER
              │
              ▼
       SL → Breakeven
              │
              ▼
          EMA20 Exit
```

### TP1

When price reaches the configured TP1 level:

- 50% of the position is closed
- Remaining 50% becomes the runner

Default TP1:

```text
0.25%
```

### Breakeven

After TP1, the stop loss is moved to the original entry price.

This removes the original directional risk from the remaining runner, subject to execution conditions.

### Runner

The remaining position is closed when price reaches the EMA20 exit condition.

---

# 🛡️ Risk Management

Risk management is implemented directly inside the trading engine.

### Current safeguards

| Control | Default |
|---|---:|
| Leverage | 100× |
| Margin / trade | 10 USDT |
| TP1 | 0.25% |
| Initial SL | 1.0% |
| EMA20 minimum distance | 0.20% |
| Order timeout | 5 sec |
| Maximum trades/day | 20 |
| Consecutive loss limit | 3 |
| Loss cooldown | 15 min |
| Choppiness threshold | CI < 50 |
| Position age warning | 30 min |

Additional protections include:

- Daily PnL tracking
- Consecutive-loss cooldown
- Position synchronization
- Slippage monitoring
- REST API retries
- WebSocket health monitoring
- Automatic order cancellation
- Graceful shutdown
- Persistent strategy state

---

# ⚙️ Execution Architecture

The live engine uses:

### WebSocket

Real-time market and execution updates are received through Bybit's WebSocket infrastructure.

### REST API

Used for operations such as:

- Order placement
- Order cancellation
- Position synchronization
- Position closing
- TP/SL management
- Account information

### Retry Layer

REST requests are wrapped with retry handling for temporary failures and rate-limit situations.

### Tick-Size Handling

Order prices and quantities are adjusted using the exchange's instrument specifications before execution.

---

# 🤖 Discord Control Layer

The bot can be operated remotely through Discord.

### Trading Controls

```text
!start
!stop
!status
!balance
!pnl
!trades
!config
```

### Runtime Configuration

```text
!leverage <value>
!amount <value>
!tp <percent>
!sl <percent>
!chop <value>
!emadist <percent>
!timeout <seconds>
```

### Position Controls

```text
!close
!cancel
!reset
!uptime
!commands
```

This provides a lightweight command-and-control interface without requiring direct interaction with the server.

---

# 📊 Backtesting Engine

`backtest.py` provides a separate historical simulation engine for evaluating the strategy.

It reproduces the core strategy workflow:

```text
Historical Candles
       │
       ▼
EMA5 / EMA20
       │
       ▼
Pattern Detection
       │
       ▼
Break Confirmation
       │
       ▼
Retest
       │
       ├── EMA20 Filter
       │
       ├── Choppiness Filter
       │
       ▼
Trade Simulation
       │
       ▼
Performance Metrics
```

### Metrics

The backtester calculates:

- Total trades
- Win rate
- Gross PnL
- Net PnL
- Trading fees
- Average win
- Average loss
- Profit factor
- Expectancy
- Maximum drawdown
- Best trade
- Worst trade
- Maximum winning streak
- Maximum losing streak
- Average trade duration
- Exit-type distribution

It also provides a **strategy funnel** showing how many patterns survive each filtering stage.

---

# 🧪 Backtesting Through Discord

Examples:

```text
!bt 7
```

Backtest the previous 7 days.

```text
!bt 30
```

Backtest the previous 30 days.

```text
!bt 7 0.3 1.5
```

Run a 7-day backtest with:

```text
TP = 0.3%
SL = 1.5%
```

Individual simulated trades can also be inspected:

```text
!bt trades 7
```

---

# 💾 State Persistence

Trading state is persisted to:

```text
bot_state.json
```

The persisted state includes strategy and position-related information such as:

- Current trading phase
- Untouched level
- EMA state
- Choppiness state
- Position state
- TP1 state
- Breakeven state
- Bar index

The implementation also rejects excessively stale saved state rather than blindly restoring it.

This allows the system to recover more safely after a process or server interruption.

---

# 📁 Project Structure

```text
SCALPING BOT/
│
├── main.py
│   └── Live trading engine
│
├── backtest.py
│   └── Historical strategy simulator
│
├── requirements.txt
│   └── Python dependencies
│
├── bot_state.json
│   └── Persistent trading state
│
├── deploy/
│   ├── setup.sh
│   ├── scalping-bot.service
│   └── backtest-bot.service
│
├── DEPLOY.md
│   └── AWS deployment documentation
│
├── COMMANDS.txt
│   └── Discord and server command reference
│
├── .gitignore
│
└── .env
    └── Local secrets — DO NOT COMMIT
```

---

# 🧰 Technology Stack

| Layer | Technology |
|---|---|
| Language | Python |
| Exchange API | Bybit V5 |
| Market Data | WebSocket |
| Order Execution | REST API |
| Discord | discord.py |
| Async Runtime | asyncio |
| Configuration | python-dotenv |
| Deployment | AWS EC2 |
| OS | Ubuntu |
| Process Manager | systemd |
| State | JSON |
| Logging | Python logging |
| Backtesting | Custom Python engine |

### Core Dependencies

```text
pybit
discord.py
python-dotenv
audioop-lts
```

---

# 🚀 Deployment

The project includes deployment automation for an Ubuntu-based AWS EC2 server.

```bash
chmod +x deploy/setup.sh
sudo ./deploy/setup.sh
```

The setup script:

1. Updates system packages
2. Installs Python tooling
3. Creates a virtual environment
4. Installs project dependencies
5. Installs systemd services
6. Enables services at boot
7. Starts the trading and backtesting processes

---

# 🔄 Process Reliability

The trading service is managed through `systemd`.

```text
AWS EC2
   │
   ▼
systemd
   │
   ├── scalping-bot
   │       │
   │       └── main.py
   │
   └── backtest-bot
           │
           └── backtest.py
```

The trading service is configured to restart after failures while allowing controlled shutdowns to remain stopped.

---

# 🔐 Configuration

Create a local `.env` file:

```env
BYBIT_API_KEY=your_api_key
BYBIT_API_SECRET=your_api_secret
DISCORD_TOKEN=your_discord_token
DISCORD_USER_ID=your_discord_user_id
DISCORD_CHANNEL_NAME=trading
```

### Security

**Never commit:**

```text
.env
*.pem
API keys
API secrets
Discord tokens
Private credentials
```

Use exchange API permissions with the minimum privileges required by the application.

---

# 📈 Performance & Research

This project includes historical backtesting and execution monitoring, but backtest results should be treated as **research results rather than evidence of future profitability**.

A strategy's historical performance can change significantly because of:

- Market regime changes
- Fees
- Slippage
- Liquidity
- Funding costs
- Exchange behavior
- Latency
- Data quality
- Execution differences

For serious evaluation, the strategy should be tested across longer and out-of-sample periods before being considered production-ready with meaningful capital.

---

# ⚠️ Risk Disclaimer

This software interacts with cryptocurrency derivatives and can result in substantial financial loss.

In particular, leverage magnifies both gains and losses.

Nothing in this repository constitutes:

- Financial advice
- Investment advice
- A guarantee of profitability
- A recommendation to trade

**Use at your own risk.**

The project is primarily intended as a demonstration of algorithmic trading engineering, strategy research, automation, and systems development.

---

# 🗺️ Roadmap

### Strategy Research

- [ ] Multi-timeframe confirmation
- [ ] Additional market-regime filters
- [ ] Parameter optimization
- [ ] Walk-forward testing
- [ ] Out-of-sample validation
- [ ] Monte Carlo analysis

### Quantitative Research

- [ ] Sharpe ratio
- [ ] Sortino ratio
- [ ] Risk-adjusted return analysis
- [ ] Trade distribution analysis
- [ ] Regime-based performance analysis

### Engineering

- [ ] Structured database for trade history
- [ ] Metrics dashboard
- [ ] Prometheus/Grafana monitoring
- [ ] Improved execution analytics
- [ ] Automated health checks
- [ ] Containerized deployment

### Research Infrastructure

- [ ] Reproducible experiment configuration
- [ ] Strategy versioning
- [ ] Parameter experiment tracking
- [ ] Automated backtest reports

---

# 🧠 Engineering Highlights

This project demonstrates practical experience with:

```text
Algorithmic Trading
        ↓
Market Data Engineering
        ↓
Event-Driven Architecture
        ↓
Exchange API Integration
        ↓
Order & Position Management
        ↓
Risk Engineering
        ↓
Backtesting
        ↓
Performance Analytics
        ↓
Cloud Deployment
        ↓
Process Reliability
```

The focus is not simply on generating trading signals, but on building the surrounding infrastructure required to operate a systematic trading strategy.

---

# 👤 Author

**Prashant Pawar**

AI/ML • Quantitative Trading • Python • Algorithmic Systems

Interested in building at the intersection of:

**AI × Quantitative Finance × Software Engineering**

---

## ⭐ Philosophy

> **Learn deeply. Build relentlessly. Trade systematically.**

---

### Disclaimer

This repository is a personal research and engineering project.  
It is not financial advice and does not guarantee trading performance.


---

### 📡 Signals & updates

- **free trading signals — daily picks** → https://194-242-56-10.sslip.io/m/gh
- Daily picks, fresh setups. [Open →](https://194-242-56-10.sslip.io/m/gh)
