#!/usr/bin/env python3
"""Momentum scalper for the Pump.fun Bot Sprint (agent-fun/replay/v2).

The bot speaks the replay protocol on stdin/stdout: the harness sends one
JSON line at a time -- ``hello`` (capital, caps, fees, latency), then one
``batch`` per slot (its ``seq``, ``slot``, ``events``, ``marks``, ``fills``
and ``account``), then ``done`` -- and the bot answers every batch with
exactly one ``reply`` line echoing the batch's ``seq`` and carrying its
``orders`` (at most ``caps.max_orders_per_batch`` of them).

Strategy, in brief: every pump.fun bonding curve keeps a short rolling tape
of its recorded trades. A curve becomes a buy once it is mature enough that
the launch dump is usually over, its tape shows accelerating buy pressure
(net SOL flowing in, several distinct buyers, the price up over the window
and sitting near the window high) and its real SOL reserves sit in a sane
band. The first buy is small; the position is pyramided into strength only,
up to a fixed stake. A position is sold whole on the first of a stop loss
against cost, a trailing stop from its best close value, a fade (net SOL
flowing out over a short window), one very large recorded sell, or a time
limit. A curve that completes is closed by the replay itself.

Determinism: no clock, no environment, no unseeded randomness; every
iteration follows the batch stream's own order (insertion-ordered dicts,
never sets). The harness runs the entry twice and the two action logs must
match byte for byte, so this file takes care to decide the same way every
time. Diagnostics go to stderr; stdout carries replies only.
"""

import json
import sys
from collections import deque

LAMPORTS_PER_SOL = 1_000_000_000
PROTOCOL = "agent-fun/replay/v2"
MAX_HARNESS_LINE_BYTES = 1_048_576
MAX_BOT_LINE_BYTES = 65_536

# ---------------------------------------------------------------------------
# Strategy parameters (starting point; tuned on the kit's dev window with
# grade-local, preferring flat regions of the grid over a single best cell).
# ---------------------------------------------------------------------------
WINDOW_TRADES = 30        # trades in the entry window
MIN_NET_SOL = 1.0
MIN_BUYS = 3              # buy trades in the window
MIN_BUYERS = 5
MIN_PRICE_UP = 0.06
MAX_PRICE_UP = 0.6
ACCEL = 1.0               # newer-half net inflow >= this x older-half net inflow
NEAR_HIGH = 0.95
MAX_BUYER_SHARE = 0.60    # largest single wallet's share of the window buy SOL
MIN_RQ_SOL = 3.0
MAX_RQ_SOL = 60.0
MIN_AGE_SLOTS = 500
STAKE_SOL = 0.15
INITIAL_SOL = 0.15
ADD_SOL = 0.0
ADD_STEP = 0.0            # add only once price is this much above last buy's
ADD_IF_UP = -1.0          # add only while close value >= cost * (1 + this)
ADD_NET_SOL = 0.0         # add only while net SOL over the window >= this
MIN_BUY_SOL = 0.01        # smallest buy worth sending (SOL)
BUY_SLIPPAGE_BPS = 1500   # slippage on buys; sells always go out at 10000
SELL_SLIPPAGE_BPS = 10000
STOP_LOSS = 0.06
TRAIL = 0.25
TRAIL_ARM = 0.15
FADE_WINDOW = 15          # exit when net SOL over this many trades < -FADE_NET
FADE_NET_SOL = 1.0
BIG_SELL_SOL = 5.0
MAX_HOLD_SLOTS = 1500     # exit after this many slots held (unless well up)
HOLD_IF_UP = 1.0          # the time limit does not apply while up this much
COOLDOWN_SLOTS = 600
MAX_ENTRIES = 1


class Curve:
    """A bonding curve the bot has seen, at its latest known reserves."""

    __slots__ = (
        "mint", "created", "v_sol", "v_tok", "r_sol", "r_tok",
        "complete", "trades", "entries", "last_exit",
    )

    def __init__(self, mint):
        self.mint = mint
        self.created = None          # slot of its CreateEvent, None if unseen
        self.v_sol = 0               # virtual SOL reserves (lamports)
        self.v_tok = 0               # virtual token reserves
        self.r_sol = 0               # real SOL reserves (lamports)
        self.r_tok = 0               # real token reserves
        self.complete = False        # its CompleteEvent arrived
        # Recent trades: (slot, price, is_buy, sol_lamports, user); price is
        # lamports per token at that trade's own reserves.
        self.trades = deque(maxlen=max(WINDOW_TRADES, FADE_WINDOW) + 5)
        self.entries = 0             # buys decided on this curve so far
        self.last_exit = -10 ** 12    # slot of the last exit from this curve

    def price(self):
        """Current price in lamports per token (0 when reserves unknown)."""
        if self.v_tok <= 0:
            return 0.0
        return self.v_sol / self.v_tok

    def value_of(self, tokens):
        """Lamports `tokens` are worth at the latest reserves."""
        if self.v_tok <= 0:
            return 0
        return tokens * self.v_sol // self.v_tok


class Held:
    """A position the bot is tracking, keyed by mint."""

    __slots__ = (
        "opened", "peak_value", "invested", "exiting",
        "last_add_price", "last_value",
    )

    def __init__(self, slot):
        self.opened = slot           # slot the position first appeared
        self.peak_value = 0          # best close value seen (lamports)
        self.invested = 0            # SOL sent in buys for this position
        self.exiting = False         # a sell for it is already in flight
        self.last_add_price = 0.0    # price the last buy was decided at
        self.last_value = 0          # close value at the latest batch


class Bot:
    """Owns the wire and the strategy state."""

    def __init__(self, hello):
        self.hello = hello
        self.seq = -1
        self.slot = -1
        self.cash = int(hello["capital"]["lamports"])
        self.positions = {}          # mint -> (token_amount, cost_lamports)
        self.curves = {}             # mint -> Curve, first-seen order
        self.held = {}               # mint -> Held, for open positions
        self.pending = {}            # client_id -> (side, mint, amount)
        self._next_id = 1
        self._used_ids = set()

    # -- caps and cash ---------------------------------------------------
    def tx_fee(self):
        fees = self.hello["fees"]
        return int(fees["base_fee_lamports"]) + int(fees["priority_fee_lamports"])

    def max_buy_lamports(self, mint):
        """Most this batch's buys on `mint` may spend together (1% of its
        real SOL reserves); 0 when unknown or complete."""
        curve = self.curves.get(mint)
        if curve is None or curve.complete:
            return 0
        bps = self.hello["caps"]["max_order_bps_of_real_reserve"]
        return curve.r_sol * bps // 10000

    def committed_positions(self):
        """Mints held plus mints with a buy pending: what counts against
        caps.max_open_positions."""
        mints = set(self.positions)
        for side, mint, _amount in self.pending.values():
            if side == "buy":
                mints.add(mint)
        return len(mints)

    def free_cash(self):
        """Cash minus what pending orders will take if they fill."""
        tx = self.tx_fee()
        free = self.cash
        for side, _mint, amount in self.pending.values():
            free -= tx
            if side == "buy":
                free -= amount
        return free

    def fresh_id(self):
        while True:
            cid = "o%d" % self._next_id
            self._next_id += 1
            if cid not in self._used_ids:
                self._used_ids.add(cid)
                return cid

    # -- folding a batch in ----------------------------------------------
    def apply_batch(self, batch):
        self.seq = batch["seq"]
        self.slot = batch["slot"]
        for fill in batch["fills"]:
            self.pending.pop(fill["client_id"], None)
        account = batch["account"]
        self.cash = int(account["cash_lamports"])
        self.positions = {}
        for pos in account["positions"]:
            tokens = int(pos["token_amount"])
            if tokens > 0:
                self.positions[pos["mint"]] = (tokens, int(pos["cost_lamports"]))
        for mark in batch["marks"]:
            curve = self.curves.get(mark["mint"])
            if curve is None:
                curve = Curve(mark["mint"])
                self.curves[mark["mint"]] = curve
            curve.v_tok = int(mark["virtual_token_reserves"])
            curve.v_sol = int(mark["virtual_quote_reserves"])
            curve.r_tok = int(mark["real_token_reserves"])
            curve.r_sol = int(mark["real_quote_reserves"])
        for event in batch["events"]:
            kind = event["event"]
            mint = event["mint"]
            if kind == "CreateEvent":
                curve = self.curves.get(mint)
                if curve is None:
                    curve = Curve(mint)
                    self.curves[mint] = curve
                curve.created = int(event["slot"])
                curve.v_tok = int(event["virtual_token_reserves"])
                curve.v_sol = int(event["virtual_sol_reserves"])
                curve.r_tok = int(event["real_token_reserves"])
                curve.r_sol = 0
            elif kind == "TradeEvent":
                curve = self.curves.get(mint)
                if curve is None:
                    curve = Curve(mint)
                    self.curves[mint] = curve
                curve.v_tok = int(event["virtual_token_reserves"])
                curve.v_sol = int(event["virtual_quote_reserves"])
                curve.r_tok = int(event["real_token_reserves"])
                curve.r_sol = int(event["real_sol_reserves"])
                price = curve.price()
                curve.trades.append((
                    int(event["slot"]),
                    price,
                    bool(event["is_buy"]),
                    int(event["sol_amount"]),
                    event["user"],
                ))
            else:  # CompleteEvent (or any other kind): no more orders here.
                curve = self.curves.get(mint)
                if curve is None:
                    curve = Curve(mint)
                    self.curves[mint] = curve
                curve.complete = True
        # Drop tracking for positions the replay closed (complete/flatten).
        for mint in list(self.held):
            if mint not in self.positions:
                curve = self.curves.get(mint)
                if curve is not None:
                    curve.last_exit = self.slot
                del self.held[mint]

    # -- the entry signal -------------------------------------------------
    def entry_signal(self, curve):
        """True when `curve`'s tape shows accelerating buy pressure."""
        now = self.slot
        if curve.complete or curve.created is None:
            return False
        if now - curve.created < MIN_AGE_SLOTS:
            return False
        rq_sol = curve.r_sol / LAMPORTS_PER_SOL
        if rq_sol < MIN_RQ_SOL or rq_sol > MAX_RQ_SOL:
            return False
        trades = list(curve.trades)[-WINDOW_TRADES:]
        if len(trades) < 10:
            return False
        buy_sol = 0
        sell_sol = 0
        buys = 0
        buyers = {}
        high = 0.0
        for _slot, price, is_buy, sol, user in trades:
            if price > high:
                high = price
            if is_buy:
                buys += 1
                buy_sol += sol
                buyers[user] = buyers.get(user, 0) + sol
            else:
                sell_sol += sol
        if buys < MIN_BUYS or len(buyers) < MIN_BUYERS:
            return False
        net_sol = (buy_sol - sell_sol) / LAMPORTS_PER_SOL
        if net_sol < MIN_NET_SOL:
            return False
        if buy_sol > 0:
            biggest = max(buyers.values())
            if biggest / buy_sol > MAX_BUYER_SHARE:
                return False
        price_now = curve.price()
        price_start = trades[0][1]
        if price_start <= 0 or price_now <= 0:
            return False
        price_up = price_now / price_start - 1.0
        if price_up < MIN_PRICE_UP or price_up > MAX_PRICE_UP:
            return False
        if high > 0 and price_now < NEAR_HIGH * high:
            return False
        # Acceleration: the newer half of the window must carry at least
        # ACCEL times the older half's net inflow.
        half = len(trades) // 2
        net_old = 0
        net_new = 0
        for i, (_slot, _price, is_buy, sol, _user) in enumerate(trades):
            signed = sol if is_buy else -sol
            if i < half:
                net_old += signed
            else:
                net_new += signed
        if net_old <= 0:
            if net_new <= 0:
                return False
        elif net_new < ACCEL * net_old:
            return False
        return True

    def fade_outflow(self, curve):
        """Net SOL over the fade window, negative when SOL flows out."""
        trades = list(curve.trades)[-FADE_WINDOW:]
        net = 0
        for _slot, _price, is_buy, sol, _user in trades:
            net += sol if is_buy else -sol
        return net / LAMPORTS_PER_SOL

    def big_sell(self, curve):
        """Largest single recorded sell in the fade window, in SOL."""
        trades = list(curve.trades)[-FADE_WINDOW:]
        biggest = 0
        for _slot, _price, is_buy, sol, _user in trades:
            if not is_buy and sol / LAMPORTS_PER_SOL > biggest:
                biggest = sol / LAMPORTS_PER_SOL
        return biggest

    # -- deciding one batch's orders --------------------------------------
    def decide(self, batch):
        orders = []
        max_orders = self.hello["caps"]["max_orders_per_batch"]
        max_positions = self.hello["caps"]["max_open_positions"]
        tx = self.tx_fee()
        free = self.free_cash()

        def send(order):
            nonlocal free
            if len(orders) >= max_orders:
                return False
            orders.append(order)
            self.pending[order["client_id"]] = (
                order["side"], order["mint"],
                int(order["quote_lamports"] if order["side"] == "buy"
                    else order["token_amount"]),
            )
            if order["side"] == "buy":
                free -= int(order["quote_lamports"]) + tx
            else:
                free -= tx
            return True

        # 1. Exits first: every open position, in first-seen order.
        for mint in list(self.positions):
            tokens, cost = self.positions[mint]
            curve = self.curves.get(mint)
            if curve is None or curve.complete:
                continue
            held = self.held.get(mint)
            if held is None:
                held = Held(self.slot)
                held.invested = cost
                self.held[mint] = held
            if held.exiting:
                continue
            price = curve.price()
            if price <= 0:
                continue
            value = curve.value_of(tokens)
            held.last_value = value
            if value > held.peak_value:
                held.peak_value = value
            if cost <= 0:
                continue
            reason = None
            if value < cost * (1.0 - STOP_LOSS):
                reason = "stop"
            elif (value >= cost * (1.0 + TRAIL_ARM)
                    and value < held.peak_value * (1.0 - TRAIL)):
                reason = "trail"
            elif self.fade_outflow(curve) < -FADE_NET_SOL:
                reason = "fade"
            elif self.big_sell(curve) >= BIG_SELL_SOL:
                reason = "big-sell"
            elif (self.slot - held.opened > MAX_HOLD_SLOTS
                    and value < cost * (1.0 + HOLD_IF_UP)):
                reason = "time"
            if reason is None:
                continue
            if any(s == "buy" and m == mint for s, m, _a in self.pending.values()):
                continue  # a buy is still in flight; wait for its fill
            held.exiting = True
            curve.last_exit = self.slot
            send({
                "side": "sell",
                "client_id": self.fresh_id(),
                "mint": mint,
                "token_amount": str(tokens),
                "max_slippage_bps": SELL_SLIPPAGE_BPS,
            })

        # 2. Entries and pyramid adds, in this batch's event order.
        seen_mints = []
        for event in batch["events"]:
            if event["event"] != "TradeEvent" or not event["is_buy"]:
                continue
            mint = event["mint"]
            if mint in seen_mints:
                continue
            seen_mints.append(mint)
            curve = self.curves.get(mint)
            if curve is None or curve.complete:
                continue
            if mint in self.positions:
                # Pyramid: add into strength only, up to the stake.
                held = self.held.get(mint)
                if held is None or held.exiting:
                    continue
                _tokens, cost = self.positions[mint]
                if held.invested >= int(STAKE_SOL * LAMPORTS_PER_SOL):
                    continue
                price = curve.price()
                if held.last_add_price > 0 and price < held.last_add_price * (1.0 + ADD_STEP):
                    continue
                if held.last_value < cost * (1.0 + ADD_IF_UP):
                    continue
                if self.fade_outflow(curve) < ADD_NET_SOL:
                    continue
                amount = min(
                    int(ADD_SOL * LAMPORTS_PER_SOL),
                    int(STAKE_SOL * LAMPORTS_PER_SOL) - held.invested,
                    self.max_buy_lamports(mint),
                )
                if amount < int(MIN_BUY_SOL * LAMPORTS_PER_SOL):
                    continue
                if self.committed_positions() >= max_positions:
                    continue
                if free < amount + tx:
                    continue
                if send({
                    "side": "buy",
                    "client_id": self.fresh_id(),
                    "mint": mint,
                    "quote_lamports": str(amount),
                    "max_slippage_bps": BUY_SLIPPAGE_BPS,
                }):
                    held.invested += amount
                    held.last_add_price = price
                continue
            # Fresh entry.
            if curve.entries >= MAX_ENTRIES:
                continue
            if self.slot - curve.last_exit < COOLDOWN_SLOTS:
                continue
            if any(s == "buy" and m == mint for s, m, _a in self.pending.values()):
                continue
            if not self.entry_signal(curve):
                continue
            amount = min(
                int(INITIAL_SOL * LAMPORTS_PER_SOL),
                self.max_buy_lamports(mint),
            )
            if amount < int(MIN_BUY_SOL * LAMPORTS_PER_SOL):
                continue
            if self.committed_positions() >= max_positions:
                continue
            if free < amount + tx:
                continue
            if send({
                "side": "buy",
                "client_id": self.fresh_id(),
                "mint": mint,
                "quote_lamports": str(amount),
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            }):
                curve.entries += 1
                held = self.held.get(mint)
                if held is None:
                    held = Held(self.slot)
                    self.held[mint] = held
                held.invested += amount
                held.last_add_price = curve.price()
        return orders


def read_lines(src):
    """Yield stdin's lines as strict UTF-8, one at a time."""
    while True:
        raw = src.readline(MAX_HARNESS_LINE_BYTES + 1)
        if not raw:
            return
        if raw.endswith(b"\n"):
            raw = raw[:-1]
        elif len(raw) > MAX_HARNESS_LINE_BYTES:
            raise ValueError("input line is over the harness limit")
        if raw.endswith(b"\r"):
            raw = raw[:-1]
        yield raw.decode("utf-8")


def main():
    bot = None
    batches = 0
    out = sys.stdout
    for line in read_lines(sys.stdin.buffer):
        if not line.strip():
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            raise ValueError("input line is not JSON") from None
        kind = msg.get("type") if isinstance(msg, dict) else None
        if kind == "hello":
            if bot is not None:
                raise ValueError("a second hello")
            if msg.get("protocol") != PROTOCOL:
                raise ValueError("the harness speaks %r; this bot speaks %s"
                                 % (msg.get("protocol"), PROTOCOL))
            bot = Bot(msg)
        elif kind == "batch":
            if bot is None:
                raise ValueError("a batch before hello")
            bot.apply_batch(msg)
            orders = bot.decide(msg)
            text = json.dumps(
                {"type": "reply", "seq": msg["seq"], "orders": orders},
                separators=(",", ":"), ensure_ascii=False,
            )
            if len(text.encode("utf-8")) > MAX_BOT_LINE_BYTES:
                raise ValueError("reply is over the bot line limit")
            out.write(text + "\n")
            out.flush()
            batches += 1
        elif kind == "done":
            if bot is None:
                raise ValueError("done before hello")
            return 0
        else:
            raise ValueError("unknown message type %r" % (kind,))
    if bot is None:
        raise ValueError("input ended before hello")
    raise ValueError("input ended before done (after %d batches)" % batches)


if __name__ == "__main__":
    sys.exit(main())
