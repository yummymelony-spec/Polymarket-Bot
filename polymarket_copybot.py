"""
╔══════════════════════════════════════════════════════════════════╗
║          POLYMARKET COPY-BOT  –  v1.0                           ║
║  Tracks Top-N Wallets, validates trades, executes proportional  ║
║  copy-orders with built-in risk management & exit logic.        ║
╚══════════════════════════════════════════════════════════════════╝

Dependencies:
    pip install websockets aiohttp python-dotenv py-clob-client requests flask groq

Usage:
    cp .env.example .env   # fill in your keys
    python polymarket_copybot.py
"""

import asyncio
import json
import logging
import os
import sys
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

try:
    import aiohttp
    import requests
    import websockets
    from dotenv import load_dotenv
    from flask import Flask, request, jsonify
except ImportError as exc:
    missing = getattr(exc, "name", None) or str(exc).split()[-1]
    print("Missing dependency:", missing)
    print("Install with: python -m pip install python-dotenv aiohttp websockets py-clob-client requests flask")
    sys.exit(1)

load_dotenv()

# ─────────────────────────────────────────────
# CONFIGURATION  (edit or use .env)
# ─────────────────────────────────────────────

POLYMARKET_WS_URL   = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
POLYMARKET_API_URL  = "https://clob.polymarket.com"
GAMMA_API_URL       = "https://gamma-api.polymarket.com"

# Auth (CLOB API key from Polymarket dashboard)
API_KEY             = os.getenv("POLY_API_KEY", "")
API_SECRET          = os.getenv("POLY_API_SECRET", "")
API_PASSPHRASE      = os.getenv("POLY_API_PASSPHRASE", "")
TELEGRAM_TOKEN      = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID    = os.getenv("TELEGRAM_CHAT_ID", "")
GROQ_API_KEY        = os.getenv("GROQ_API_KEY", "")
WEBHOOK_URL         = os.getenv("WEBHOOK_URL", "")
PORT                = int(os.getenv("PORT", "5000"))
TARGET_WALLETS_ENV   = os.getenv("TARGET_WALLETS", "")
FALLBACK_WALLETS     = [w.strip().lower() for w in TARGET_WALLETS_ENV.split(",") if w.strip()]
trade_history: list[dict] = []

# ── TARGETS ──────────────────────────────────
TOP_N_WALLETS       = 10          # How many leaderboard wallets to track
LEADERBOARD_REFRESH = 300         # Seconds between leaderboard re-fetches

# ── BUDGET ───────────────────────────────────
TOTAL_BUDGET_USDC   = float(os.getenv("BUDGET_USDC", "500"))
MAX_RISK_PER_TRADE  = 0.05        # Max 5 % of budget per single trade
MAX_OPEN_TRADES     = 8           # Hard cap on concurrent positions
MAX_DAILY_LOSS_PCT  = 0.10        # Stop trading if daily loss > 10 %

# ── COPY FILTERS ─────────────────────────────
MAX_COPY_DELAY_SEC  = 10          # Reject if trade is older than this
MAX_PRICE_SLIP_PCT  = 0.03        # Reject if current price > 3 % worse
MIN_MARKET_LIQ_USDC = 5_000       # Skip illiquid markets
MIN_TRADE_SIZE_USDC = 20          # Ignore dust trades from target wallet

# ── EXIT RULES ───────────────────────────────
TAKE_PROFIT_MULT    = 1.15        # Exit when price +15 %
STOP_LOSS_MULT      = 0.88        # Exit when price -12 %
MAX_HOLD_SECONDS    = 3_600       # Force-exit after 1 hour

# ── DUMB-TRADE BLOCKER ───────────────────────
# A trade is considered "dumb" if the implied probability is > 95 % or < 2 %
# (copying near-certain outcomes or hopeless bets delivers near-zero edge)
DUMB_PRICE_HIGH     = 0.95
DUMB_PRICE_LOW      = 0.02

# ─────────────────────────────────────────────
# DATA MODELS
# ─────────────────────────────────────────────

@dataclass
class Trade:
    trade_id:  str
    wallet:    str
    market_id: str
    outcome:   str          # "YES" or "NO"
    side:      str          # "BUY" or "SELL"
    price:     float
    size_usdc: float
    timestamp: float        # unix seconds

@dataclass
class Position:
    market_id:  str
    outcome:    str
    entry_price: float
    size_usdc:  float
    opened_at:  float
    trade_id:   str         # source trade that triggered this copy

@dataclass
class BotState:
    budget_remaining: float = field(default_factory=lambda: TOTAL_BUDGET_USDC)
    open_positions:   dict  = field(default_factory=dict)   # market_id -> Position
    seen_trade_ids:   set   = field(default_factory=set)
    daily_pnl:        float = 0.0
    daily_reset_ts:   float = field(default_factory=time.time)
    total_copied:     int   = 0
    total_rejected:   int   = 0
    wins:             int   = 0
    losses:           int   = 0

# ─────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("copybot")

# ─────────────────────────────────────────────
# LEADERBOARD FETCHER
# ─────────────────────────────────────────────

async def fetch_top_wallets(session: aiohttp.ClientSession, n: int = TOP_N_WALLETS) -> list[str]:
    """
    Fetches the Polymarket leaderboard and returns the top-N wallet addresses.
    Endpoint: GET /leaderboard  (Gamma API)
    """
    try:
        url = f"{GAMMA_API_URL}/leaderboard"
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                data = await resp.json()
                wallets = [entry["address"].lower() for entry in data[:n] if "address" in entry]
                log.info("🏆  Top-%d wallets fetched: %s", len(wallets), [w[:8]+"…" for w in wallets])
                return wallets
            log.warning("Leaderboard fetch failed: HTTP %s", resp.status)
    except Exception as exc:
        log.error("Leaderboard error: %s", exc)

    # API fallback failed: try scraping the leaderboard page
    return await fetch_top_wallets_from_page(session, n)


async def fetch_top_wallets_from_page(session: aiohttp.ClientSession, n: int = TOP_N_WALLETS) -> list[str]:
    """Fetches the leaderboard page and parses wallet addresses from the HTML."""
    url = "https://polymarket.com/leaderboard"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status != 200:
                log.warning("Leaderboard page fetch failed: HTTP %s", resp.status)
                return []
            html = await resp.text()
            wallets = []
            for match in __import__("re").finditer(r"0x[a-fA-F0-9]{40}", html):
                wallet = match.group(0).lower()
                if wallet not in wallets:
                    wallets.append(wallet)
                if len(wallets) >= n:
                    break
            if wallets:
                log.info("🏆  Top-%d wallets scraped from page: %s", len(wallets), [w[:8]+"…" for w in wallets])
                return wallets
            log.warning("No wallets found on leaderboard page")
    except Exception as exc:
        log.error("Leaderboard page error: %s", exc)
    return []

# ─────────────────────────────────────────────
# MARKET DATA HELPERS
# ─────────────────────────────────────────────

async def get_current_price(session: aiohttp.ClientSession, market_id: str, outcome: str) -> Optional[float]:
    """Fetches the mid-price for a given market outcome from the CLOB."""
    try:
        url = f"{POLYMARKET_API_URL}/price?token_id={market_id}&side={'BUY' if outcome=='YES' else 'SELL'}"
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
            if resp.status != 200:
                return None
            data = await resp.json()
            return float(data.get("price", 0))
    except Exception:
        return None

async def get_market_liquidity(session: aiohttp.ClientSession, market_id: str) -> float:
    """Returns total USDC liquidity for a market."""
    try:
        url = f"{POLYMARKET_API_URL}/orderbook/{market_id}"
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
            if resp.status != 200:
                return 0.0
            data = await resp.json()
            bids = sum(float(b["size"]) * float(b["price"]) for b in data.get("bids", []))
            asks = sum(float(a["size"]) * float(a["price"]) for a in data.get("asks", []))
            return bids + asks
    except Exception:
        return 0.0

async def send_telegram_notification(session: aiohttp.ClientSession, message: str) -> None:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return

    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "disable_web_page_preview": True,
        "disable_notification": False,
    }
    try:
        async with session.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json=payload,
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            if resp.status != 200:
                text = await resp.text()
                log.warning("Telegram notify failed: %s %s", resp.status, text)
    except Exception as exc:
        log.warning("Telegram notify error: %s", exc)

# ─────────────────────────────────────────────
# TELEGRAM + TRADE HISTORY
# ─────────────────────────────────────────────

def save_trade(trade: dict):
    """Speichert eine kopierte Trade-Historie im Speicher."""
    trade_history.append({
        "market": trade.get("market"),
        "side": trade.get("side"),
        "price": trade.get("price"),
        "size": trade.get("size"),
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    })
    if len(trade_history) > 100:
        trade_history.pop(0)


def handle_command(command: str) -> Optional[str]:
    if command == "/lasttrades":
        if not trade_history:
            return "📭 Noch keine Trades gespeichert."
        lines = ["📊 *Letzte Trades:*"]
        for t in trade_history[-5:][::-1]:
            lines.append(
                f"• {t.get('market','?')} | {t.get('side','?')} @ {t.get('price','?')} | Größe: ${t.get('size','?')} | {t.get('timestamp','?')}"
            )
        return "\n".join(lines)

    if command == "/status":
        return f"✅ Bot läuft. {len(trade_history)} Trades in der Historie."

    if command == "/portfolio":
        if not trade_history:
            return "📭 Noch keine Trades."
        markets = {}
        for t in trade_history:
            m = t.get("market", "?")
            markets[m] = markets.get(m, 0) + float(t.get("size", 0) or 0)
        lines = ["💼 *Portfolio-Übersicht:*"]
        for m, total in markets.items():
            lines.append(f"• {m}: ${total:.2f} investiert")
        return "\n".join(lines)

    if command == "/help":
        return (
            "📌 Befehle:\n"
            "/lasttrades - Zeigt die letzten kopierten Trades\n"
            "/status - Zeigt den Bot-Status\n"
            "/portfolio - Zeigt investierte Summen pro Markt\n"
            "/help - Zeigt diese Hilfe"
        )

    return None


def ask_ai(user_question: str) -> str:
    if not GROQ_API_KEY:
        return (
            "🤖 KI ist nicht konfiguriert. "
            "Nutze /help für verfügbare Befehle oder setze GROQ_API_KEY in der .env."
        )

    try:
        from groq import Groq
    except ImportError:
        return (
            "🤖 Groq ist nicht installiert. "
            "Installiere das Paket mit: python -m pip install groq"
        )

    client = Groq(api_key=GROQ_API_KEY)
    if trade_history:
        trades_text = json.dumps(trade_history[-20:], ensure_ascii=False, indent=2)
        context = f"Hier sind die letzten Trades des Bots:\n{trades_text}"
    else:
        context = "Es wurden noch keine Trades aufgezeichnet."

    payload = [
        {"role": "system", "content": "Du bist ein hilfreicher Trading-Assistent. Du beantwortest Fragen zur Trade-Historie und schreibst kurz auf Deutsch."},
        {"role": "user", "content": f"{context}\n\nFrage: {user_question}"},
    ]

    try:
        response = client.chat.completions.create(
            model="llama-3.3-70b-versatile",
            messages=payload,
        )
        return response.choices[0].message.content
    except Exception as exc:
        log.warning("Groq request failed: %s", exc)
        return "🤖 KI-Anfrage fehlgeschlagen. Bitte versuche es später erneut."


def send_telegram(chat_id: str, text: str):
    if not TELEGRAM_TOKEN:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    requests.post(url, json={
        "chat_id":    chat_id,
        "text":       text,
        "parse_mode": "Markdown",
    })


app = Flask(__name__)

@app.route("/webhook", methods=["POST"])
def webhook():
    data = request.json
    try:
        msg = data["message"]
        chat_id = str(msg["chat"]["id"])
        text = msg.get("text", "").strip()
        if not text:
            return jsonify(ok=True)

        reply = handle_command(text)
        if reply is None:
            reply = ask_ai(text)

        send_telegram(chat_id, reply)
    except Exception as e:
        log.warning("Webhook error: %s", e)
    return jsonify(ok=True)


def register_webhook():
    if not WEBHOOK_URL or not TELEGRAM_TOKEN:
        log.info("Telegram webhook not configured; set WEBHOOK_URL and TELEGRAM_TOKEN in .env")
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/setWebhook"
    r = requests.post(url, json={"url": f"{WEBHOOK_URL}/webhook"})
    log.info("Webhook registriert: %s", r.text)


def start_webhook_server():
    register_webhook()
    app.run(host="0.0.0.0", port=PORT)

# ─────────────────────────────────────────────
# VALIDATION ENGINE
# ─────────────────────────────────────────────

async def validate_trade(
    trade: Trade,
    state: BotState,
    session: aiohttp.ClientSession,
) -> tuple[bool, str]:
    """
    Returns (ok, reason).  ok=True means the trade passes all checks.
    """

    # 1. De-duplicate
    if trade.trade_id in state.seen_trade_ids:
        return False, "duplicate"

    # 2. Only copy BUY orders
    if trade.side != "BUY":
        return False, "sell-order (skip)"

    # 3. Staleness check
    age = time.time() - trade.timestamp
    if age > MAX_COPY_DELAY_SEC:
        return False, f"stale ({age:.1f}s old)"

    # 4. Minimum size
    if trade.size_usdc < MIN_TRADE_SIZE_USDC:
        return False, f"dust trade (${trade.size_usdc:.2f})"

    # 5. Budget & position cap
    if len(state.open_positions) >= MAX_OPEN_TRADES:
        return False, "max open trades reached"
    if state.budget_remaining < 5:
        return False, "insufficient budget"

    # 6. Daily loss limit
    daily_loss_limit = TOTAL_BUDGET_USDC * MAX_DAILY_LOSS_PCT
    if state.daily_pnl < -daily_loss_limit:
        return False, f"daily loss limit hit (${state.daily_pnl:.2f})"

    # 7. Dumb-trade blocker  ← the "dümmster Trade" guard
    if trade.price >= DUMB_PRICE_HIGH:
        return False, f"near-certain outcome (price={trade.price:.2f}) – no edge"
    if trade.price <= DUMB_PRICE_LOW:
        return False, f"near-zero probability (price={trade.price:.2f}) – too risky"

    # 8. Liquidity check
    liq = await get_market_liquidity(session, trade.market_id)
    if liq < MIN_MARKET_LIQ_USDC:
        return False, f"illiquid market (${liq:.0f})"

    # 9. Price slippage check
    current_price = await get_current_price(session, trade.market_id, trade.outcome)
    if current_price is not None and current_price > trade.price * (1 + MAX_PRICE_SLIP_PCT):
        return False, f"price slipped {((current_price/trade.price)-1)*100:.1f}%"

    return True, "ok"

# ─────────────────────────────────────────────
# POSITION SIZING
# ─────────────────────────────────────────────

def calculate_size(trade: Trade, state: BotState) -> float:
    """
    Proportional sizing:
      - Base = budget * MAX_RISK_PER_TRADE
      - Scale down further if the original trade is large
        (so we never over-leverage relative to the top trader's conviction)
    """
    base = state.budget_remaining * MAX_RISK_PER_TRADE
    # Never copy more than 10 % of the original trade's notional
    proportional_cap = trade.size_usdc * 0.10
    amount = min(base, proportional_cap)
    # Round down to 2 decimals
    return round(max(amount, 0), 2)

# ─────────────────────────────────────────────
# EXECUTION ENGINE
# ─────────────────────────────────────────────

async def execute_buy(
    session: aiohttp.ClientSession,
    market_id: str,
    outcome: str,
    amount_usdc: float,
    price: float,
) -> Optional[str]:
    """
    Places a limit buy order via the Polymarket CLOB API.
    Returns order_id on success, None on failure.

    In LIVE mode this hits the real API.
    Set DRY_RUN=1 in .env to simulate without spending real money.
    """
    if os.getenv("DRY_RUN", "1") == "1":
        fake_id = f"dry_{int(time.time()*1000)}"
        log.info("🟡  DRY-RUN  BUY  market=%s  side=%s  $%.2f  @%.3f  → %s",
                 market_id[:10], outcome, amount_usdc, price, fake_id)
        return fake_id

    headers = {
        "POLY-API-KEY":        API_KEY,
        "POLY-API-SECRET":     API_SECRET,
        "POLY-API-PASSPHRASE": API_PASSPHRASE,
        "Content-Type":        "application/json",
    }
    payload = {
        "market":     market_id,
        "side":       "BUY",
        "outcome":    outcome,
        "price":      str(round(price, 4)),
        "size":       str(round(amount_usdc / price, 4)),   # shares
        "order_type": "LIMIT",
        "time_in_force": "GTC",
    }
    try:
        async with session.post(
            f"{POLYMARKET_API_URL}/order",
            headers=headers,
            json=payload,
            timeout=aiohttp.ClientTimeout(total=8),
        ) as resp:
            data = await resp.json()
            if resp.status in (200, 201):
                order_id = data.get("orderID", data.get("id", "unknown"))
                log.info("✅  ORDER PLACED  %s  %s  $%.2f  @%.3f  id=%s",
                         market_id[:10], outcome, amount_usdc, price, order_id)
                return order_id
            else:
                log.error("❌  Order failed (%s): %s", resp.status, data)
                return None
    except Exception as exc:
        log.error("❌  Execute error: %s", exc)
        return None

async def execute_sell(
    session: aiohttp.ClientSession,
    position: Position,
    reason: str,
) -> bool:
    """Closes a position (sell)."""
    if os.getenv("DRY_RUN", "1") == "1":
        log.info("🟡  DRY-RUN  SELL  market=%s  %s  [%s]",
                 position.market_id[:10], position.outcome, reason)
        return True

    headers = {
        "POLY-API-KEY":        API_KEY,
        "POLY-API-SECRET":     API_SECRET,
        "POLY-API-PASSPHRASE": API_PASSPHRASE,
        "Content-Type":        "application/json",
    }
    payload = {
        "market":     position.market_id,
        "side":       "SELL",
        "outcome":    position.outcome,
        "size":       str(round(position.size_usdc / position.entry_price, 4)),
        "order_type": "MARKET",
    }
    try:
        async with session.post(
            f"{POLYMARKET_API_URL}/order",
            headers=headers,
            json=payload,
            timeout=aiohttp.ClientTimeout(total=8),
        ) as resp:
            ok = resp.status in (200, 201)
            log.info("%s  CLOSE  %s  [%s]",
                     "✅" if ok else "❌", position.market_id[:10], reason)
            return ok
    except Exception as exc:
        log.error("Sell error: %s", exc)
        return False

# ─────────────────────────────────────────────
# EXIT MONITOR  (runs as background task)
# ─────────────────────────────────────────────

async def monitor_exits(state: BotState, session: aiohttp.ClientSession):
    """Periodically checks all open positions against exit rules."""
    while True:
        await asyncio.sleep(15)
        to_close: list[tuple[str, str]] = []

        for mkt_id, pos in list(state.open_positions.items()):
            current = await get_current_price(session, pos.market_id, pos.outcome)
            if current is None:
                continue

            age = time.time() - pos.opened_at
            pnl_pct = current / pos.entry_price

            reason = None
            if pnl_pct >= TAKE_PROFIT_MULT:
                reason = f"take-profit +{(pnl_pct-1)*100:.1f}%"
            elif pnl_pct <= STOP_LOSS_MULT:
                reason = f"stop-loss {(pnl_pct-1)*100:.1f}%"
            elif age >= MAX_HOLD_SECONDS:
                reason = f"max-hold {age/3600:.1f}h"

            if reason:
                to_close.append((mkt_id, reason))
                realized = (current - pos.entry_price) * (pos.size_usdc / pos.entry_price)
                state.daily_pnl += realized
                state.budget_remaining += pos.size_usdc + realized
                if realized >= 0:
                    state.wins += 1
                else:
                    state.losses += 1
                log.info("📤  EXIT  %s  PnL $%.2f  [%s]",
                         mkt_id[:10], realized, reason)
                await send_telegram_notification(
                    session,
                    (
                        f"📤 EXIT\n"
                        f"Market: {mkt_id[:12]}...\n"
                        f"Outcome: {pos.outcome}\n"
                        f"PnL: ${realized:.2f}\n"
                        f"Reason: {reason}"
                    ),
                )

        for mkt_id, reason in to_close:
            pos = state.open_positions.pop(mkt_id, None)
            if pos:
                await execute_sell(session, pos, reason)

# ─────────────────────────────────────────────
# COPY PIPELINE  (called for each valid target trade)
# ─────────────────────────────────────────────

async def process_trade(
    trade: Trade,
    state: BotState,
    session: aiohttp.ClientSession,
):
    ok, reason = await validate_trade(trade, state, session)
    state.seen_trade_ids.add(trade.trade_id)

    if not ok:
        state.total_rejected += 1
        log.debug("⏭  SKIP  %s  → %s", trade.trade_id[:10], reason)
        return

    amount = calculate_size(trade, state)
    if amount < 1:
        log.debug("⏭  SKIP  sizing too small ($%.2f)", amount)
        return

    order_id = await execute_buy(session, trade.market_id, trade.outcome, amount, trade.price)
    if order_id:
        state.budget_remaining -= amount
        state.total_copied += 1
        state.open_positions[trade.market_id] = Position(
            market_id=trade.market_id,
            outcome=trade.outcome,
            entry_price=trade.price,
            size_usdc=amount,
            opened_at=time.time(),
            trade_id=trade.trade_id,
        )
        save_trade({
            "market": trade.market_id,
            "side": trade.outcome,
            "price": trade.price,
            "size": amount,
        })
        log.info(
            "📥  COPY  wallet=%s  market=%s  %s  $%.2f  @%.3f",
            trade.wallet[:8], trade.market_id[:10], trade.outcome, amount, trade.price,
        )
        await send_telegram_notification(
            session,
            (
                f"📥 COPY\n"
                f"Wallet: {trade.wallet[:10]}...\n"
                f"Market: {trade.market_id[:12]}...\n"
                f"Side: {trade.outcome}\n"
                f"Size: ${amount:.2f}\n"
                f"Price: {trade.price:.3f}"
            ),
        )

# ─────────────────────────────────────────────
# WEBSOCKET LISTENER
# ─────────────────────────────────────────────

def parse_ws_trade(raw: dict, target_wallets: set[str]) -> Optional[Trade]:
    """
    Parses a raw WebSocket message into a Trade if it belongs to a tracked wallet.
    Polymarket WS trade event shape (approximate):
    {
      "event_type": "trade",
      "id": "abc123",
      "maker_address": "0x...",
      "asset_id": "0x...",
      "outcome": "YES",
      "side": "BUY",
      "price": "0.63",
      "size": "500",
      "timestamp": "1710000000"
    }
    """
    if raw.get("event_type") != "trade":
        return None
    wallet = raw.get("maker_address", "").lower()
    if wallet not in target_wallets:
        return None
    try:
        return Trade(
            trade_id  = raw["id"],
            wallet    = wallet,
            market_id = raw["asset_id"],
            outcome   = raw.get("outcome", "YES"),
            side      = raw.get("side", "BUY").upper(),
            price     = float(raw["price"]),
            size_usdc = float(raw["size"]),
            timestamp = float(raw["timestamp"]),
        )
    except (KeyError, ValueError) as exc:
        log.debug("Parse error: %s  raw=%s", exc, raw)
        return None

async def ws_listener(
    state: BotState,
    session: aiohttp.ClientSession,
    target_wallets_ref: list[str],
):
    """Maintains a persistent WebSocket connection and feeds trades into the pipeline."""
    while True:
        try:
            async with websockets.connect(
                POLYMARKET_WS_URL,
                ping_interval=20,
                ping_timeout=10,
            ) as ws:
                # Subscribe to all trade events
                await ws.send(json.dumps({"type": "subscribe", "channel": "trades"}))
                log.info("🔌  WebSocket connected – listening for trades…")

                async for message in ws:
                    try:
                        raw = json.loads(message)
                    except json.JSONDecodeError:
                        continue

                    target_set = set(target_wallets_ref)
                    trade = parse_ws_trade(raw, target_set)
                    if trade:
                        asyncio.create_task(process_trade(trade, state, session))

        except (websockets.ConnectionClosed, ConnectionError) as exc:
            log.warning("WS disconnected (%s) – reconnecting in 3s…", exc)
            await asyncio.sleep(3)
        except Exception as exc:
            log.error("WS error: %s – reconnecting in 5s…", exc)
            await asyncio.sleep(5)

# ─────────────────────────────────────────────
# LEADERBOARD REFRESH LOOP
# ─────────────────────────────────────────────

async def leaderboard_loop(
    session: aiohttp.ClientSession,
    target_wallets_ref: list[str],
):
    """Periodically refreshes the top-N wallet list."""
    while True:
        new_wallets = await fetch_top_wallets(session)
        if new_wallets:
            target_wallets_ref.clear()
            target_wallets_ref.extend(new_wallets)
        elif FALLBACK_WALLETS and not target_wallets_ref:
            target_wallets_ref.clear()
            target_wallets_ref.extend(FALLBACK_WALLETS)
            log.info("Using fallback target wallets from TARGET_WALLETS env")
            await send_telegram_notification(
                session,
                "⚠️ Leaderboard fetch failed, using fallback TARGET_WALLETS from .env",
            )
        await asyncio.sleep(LEADERBOARD_REFRESH)

# ─────────────────────────────────────────────
# STATS PRINTER
# ─────────────────────────────────────────────

async def stats_printer(state: BotState):
    """Prints a summary every 60 seconds."""
    while True:
        await asyncio.sleep(60)
        wr = (state.wins / (state.wins + state.losses) * 100) if (state.wins + state.losses) else 0
        log.info(
            "📊  STATS │ Budget $%.2f │ Open %d │ Copied %d │ Rejected %d │ "
            "Daily PnL $%.2f │ W/L %d/%d (%.0f%%)",
            state.budget_remaining,
            len(state.open_positions),
            state.total_copied,
            state.total_rejected,
            state.daily_pnl,
            state.wins, state.losses, wr,
        )

# ─────────────────────────────────────────────
# HEARTBEAT  (runs as background task)
# ─────────────────────────────────────────────

async def heartbeat(session: aiohttp.ClientSession):
    """Sends a short 'Bot is alive' message to Telegram every 5 minutes."""
    while True:
        await asyncio.sleep(300)  # 5 minutes
        await send_telegram_notification(session, "💚 Bot läuft noch")

# ─────────────────────────────────────────────
# DAILY RESET
# ─────────────────────────────────────────────

async def daily_reset(state: BotState):
    """Resets daily PnL tracker at midnight UTC."""
    while True:
        now = datetime.now(timezone.utc)
        next_midnight = now.replace(hour=0, minute=0, second=5, microsecond=0)
        if next_midnight <= now:
            next_midnight = next_midnight.replace(day=now.day + 1)
        wait = (next_midnight - now).total_seconds()
        await asyncio.sleep(wait)
        state.daily_pnl = 0.0
        state.daily_reset_ts = time.time()
        log.info("🌅  Daily PnL reset.")

# ─────────────────────────────────────────────
# MAIN ENTRY POINT
# ─────────────────────────────────────────────

async def main():
    log.info("═" * 60)
    log.info("  POLYMARKET COPY-BOT  starting up")
    log.info("  Budget:       $%.2f USDC", TOTAL_BUDGET_USDC)
    log.info("  Tracking top: %d wallets", TOP_N_WALLETS)
    log.info("  Mode:         %s", "DRY-RUN (no real money)" if os.getenv("DRY_RUN","1")=="1" else "🔴 LIVE")
    log.info("═" * 60)

    state = BotState()
    target_wallets: list[str] = []

    connector = aiohttp.TCPConnector(limit=50)
    async with aiohttp.ClientSession(connector=connector) as session:
        # Initial leaderboard fetch
        initial = await fetch_top_wallets(session)
        if initial:
            target_wallets.extend(initial)
        elif FALLBACK_WALLETS:
            target_wallets.extend(FALLBACK_WALLETS)
            log.info("Using fallback target wallets from TARGET_WALLETS env: %s", [w[:8] + "…" for w in target_wallets])
        else:
            log.warning("No target wallets available. Set TARGET_WALLETS in .env or fix leaderboard fetch.")

        await send_telegram_notification(
            session,
            f"Polymarket Copy-Bot started in {'DRY-RUN' if os.getenv('DRY_RUN','1')=='1' else 'LIVE'} mode with ${TOTAL_BUDGET_USDC:.2f} budget.",
        )

        if WEBHOOK_URL and TELEGRAM_TOKEN:
            webhook_thread = threading.Thread(target=start_webhook_server, daemon=True)
            webhook_thread.start()
        else:
            log.info("Telegram webhook server not started because WEBHOOK_URL is not configured.")

        # Launch all coroutines concurrently
        await asyncio.gather(
            ws_listener(state, session, target_wallets),
            monitor_exits(state, session),
            leaderboard_loop(session, target_wallets),
            stats_printer(state),
            daily_reset(state),
            heartbeat(session),
        )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Bot stopped by user.")
