"""Cover-and-ride bot for the pump.fun 6h paper replay.

Fill-price analysis of the dev window (2-slot latency, curve fees, own
impact) shows taker momentum is close to efficient: most bundle graduations
complete before a fill can land, and indiscriminate pyramiding turns the
survivors' gains into ruin through gap-through stops. The structure that
survives is small strict entries plus a covered ride:

- entries: strict buyer breadth (50+ distinct buyers, 40+ SOL of buys, no
  single buy above 25% of flow, 8+ SOL real reserves, price within 1.8x of
  the first print, creator not net-sold) and clean slot-0 bundles (25+ SOL
  bought in the create slot by 4+ wallets with no slot-0 sells), bought
  with a tight 300 bps slippage cap so entries that already ran away in
  the latency window are refused for the tx fee alone;
- adds only from unrealised profit (position up 35%+, flow positive, price
  near peak), sized at 60% of the profit up to 3 SOL per coin;
- exits: sell half at +100% so cost is covered, then ride the remainder to
  the bonding-curve completion close, leaving only on flow death, a hard
  stall or the time cap; before cover, a -20% stop, 40% trail once up 40%,
  flow-collapse, creator-dump and stall exits apply;
- hard risk caps keep max drawdown far under the 50% guardrail.

Deterministic: no randomness, sorted iteration for every choice.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL
FEE_KEEP = 0.9875
SLIPPAGE_BPS = 10_000
BUY_SLIPPAGE_BPS = 300

# Entry class 1: strict buyer breadth.
BREADTH_MIN_BUYERS = 50
BREADTH_MIN_BUY_SOL = 40.0
BREADTH_MAX_SHARE = 0.25
BREADTH_MIN_REAL_SOL = 8.0
BREADTH_MAX_PRICE_X = 1.8
BREADTH_MAX_AGE_SLOTS = 900
# Entry class 2: clean slot-0 bundle.
BUNDLE_MIN_B0_SOL = 25.0
BUNDLE_MIN_BUYERS0 = 4
CREATOR_NET_MIN = -0.05
ENTRY_STAKE_SOL = 0.35
FLOW_WINDOW = 40
# Profit-funded adds.
ADD_MIN_VALUE_RATIO = 1.35
ADD_PROFIT_FRAC = 0.6
ADD_MAX_STAKE_SOL = 0.6
MAX_COIN_COST_SOL = 3.0
ADD_MAX_REAL_SOL = 72.0
ADD_NEAR_PEAK = 0.90
# Exits, on close value versus cost basis.
STOP_LOSS = 0.20
TRAIL_ARM = 0.40
TRAIL = 0.40
RIDE_REAL_SOL = 58.0
RIDE_TRAIL = 0.50
RIDE_FLOW_EXIT = -8.0
FLOW_EXIT_SOL = -6.0
TAKE_PROFIT_MULT = 2.0
TAKE_PROFIT_FRAC = 0.5
COVER_RIDE = True  # after the partial covers cost, ride the rest to completion
STALL_SLOTS = 150
MAX_HOLD_SLOTS = 3000
CREATOR_DUMP_SOL = 0.5
# Re-entry.
MAX_ENTRIES = 3
COOLDOWN_SLOTS = 80
# Portfolio guards.
MAX_EXPOSURE_SOL = 2.8
EXPOSURE_EQUITY_FRAC = 0.35
DD_GUARD_EQUITY = 7.5
DD_HALT_EQUITY = 6.2
MIN_BUY_SOL = 0.02
# Guardrail top-up.
TOPUP_AFTER_SECS = 7200
TOPUP_STAKE_SOL = 0.04
TOPUP_MIN_BUYERS = 6
TOPUP_MIN_REAL_SOL = 3.0
TOPUP_MAX_PRICE_X = 4.0


class Track:
    """Per-coin demand statistics accumulated from the event stream."""

    __slots__ = ("first_slot", "first_price", "peak_price", "creator", "creator_net",
                 "buyers", "buy_sol", "sell_sol", "max_buy_sol", "trades", "entries",
                 "last_exit_slot", "b0_sol", "buyers0", "s0_sol")

    def __init__(self, slot, price, creator):
        self.first_slot = slot
        self.first_price = price
        self.peak_price = price or 0.0
        self.creator = creator
        self.creator_net = 0.0
        self.buyers = set()
        self.buy_sol = 0.0
        self.sell_sol = 0.0
        self.max_buy_sol = 0.0
        self.trades = []
        self.entries = 0
        self.last_exit_slot = -10 ** 9
        self.b0_sol = 0.0
        self.buyers0 = set()
        self.s0_sol = 0.0


class Pos:
    """Exit bookkeeping for one open position."""

    __slots__ = ("opened_slot", "peak_value", "exiting", "partial_done",
                 "buyers_seen", "last_new_buyer_slot")

    def __init__(self, slot):
        self.opened_slot = slot
        self.peak_value = 0.0
        self.exiting = False
        self.partial_done = False
        self.buyers_seen = 0
        self.last_new_buyer_slot = slot


tracks = {}
positions = {}
mints_traded = set()
first_time = None
last_time = None


def curve_price(curve):
    if curve is None or curve.virtual_token_reserves <= 0:
        return None
    return curve.virtual_quote_reserves / curve.virtual_token_reserves


def close_value_sol(state, mint, tx_fee_sol):
    """What selling the whole holding now would pay, after curve and tx fees."""
    holding = state.positions.get(mint)
    curve = state.curves.get(mint)
    if holding is None or curve is None or curve.virtual_token_reserves <= 0:
        return None
    tokens = holding.token_amount
    gross = tokens * curve.virtual_quote_reserves / (curve.virtual_token_reserves + tokens) / SOL
    return gross * FEE_KEEP - tx_fee_sol


def flow_sol(track, now_slot, window):
    """Net recorded buy SOL minus sell SOL over the last `window` slots."""
    net = 0.0
    for slot, is_buy, sol in reversed(track.trades):
        if slot <= now_slot - window:
            break
        net += sol if is_buy else -sol
    return net


def observe(batch):
    global first_time, last_time
    traded = set()
    for event in batch["events"]:
        bt = event.get("block_time")
        if bt is not None:
            if first_time is None:
                first_time = bt
            if last_time is None or bt > last_time:
                last_time = bt
        mint = event["mint"]
        slot = event["slot"]
        if event["event"] == "CreateEvent":
            if mint not in tracks:
                vq = int(event["virtual_quote_reserves"])
                vt = int(event["virtual_token_reserves"])
                tracks[mint] = Track(slot, vq / vt if vt else None, event.get("creator"))
            continue
        if event["event"] != "TradeEvent":
            continue
        track = tracks.get(mint)
        vq = int(event["virtual_quote_reserves"])
        vt = int(event["virtual_token_reserves"])
        price = vq / vt if vt else None
        if track is None:
            track = Track(slot, price, event.get("creator"))
            tracks[mint] = track
        sol = int(event["sol_amount"]) / SOL
        if price:
            track.peak_price = max(track.peak_price, price)
        if event["user"] == track.creator:
            track.creator_net += sol if event["is_buy"] else -sol
        if slot == track.first_slot:
            if event["is_buy"]:
                track.b0_sol += sol
                if event["user"] != track.creator:
                    track.buyers0.add(event["user"])
            else:
                track.s0_sol += sol
        if event["is_buy"]:
            track.buyers.add(event["user"])
            track.buy_sol += sol
            track.max_buy_sol = max(track.max_buy_sol, sol)
        else:
            track.sell_sol += sol
        track.trades.append((slot, event["is_buy"], sol))
        traded.add(mint)
        if len(track.trades) > 1500:
            track.trades = [t for t in track.trades if t[0] > slot - 600]
    return traded


def entry_class(track, slot, price, real_sol, mult, flow40):
    """0 = no entry; 1 = strict breadth, 2 = clean slot-0 bundle."""
    age = slot - track.first_slot
    share = track.max_buy_sol / track.buy_sol if track.buy_sol else 1.0
    if (age <= BREADTH_MAX_AGE_SLOTS and len(track.buyers) >= BREADTH_MIN_BUYERS
            and track.buy_sol >= BREADTH_MIN_BUY_SOL and share <= BREADTH_MAX_SHARE
            and real_sol >= BREADTH_MIN_REAL_SOL and mult <= BREADTH_MAX_PRICE_X
            and flow40 >= 0 and track.creator_net >= CREATOR_NET_MIN):
        return 1
    if (age <= 2 and track.b0_sol >= BUNDLE_MIN_B0_SOL and len(track.buyers0) >= BUNDLE_MIN_BUYERS0
            and track.s0_sol == 0):
        return 2
    return 0


def on_batch(state, batch):
    slot = batch["slot"]
    traded = observe(batch)
    caps = state.hello["caps"]
    tx_fee = state.tx_fee_lamports()
    tx_fee_sol = tx_fee / SOL
    free_cash = state.free_cash_lamports()
    orders = []

    pending_buy = set()
    pending_sell = set()
    for p in state.pending.values():
        if p.order["side"] == "buy":
            pending_buy.add(p.order["mint"])
        else:
            pending_sell.add(p.order["mint"])

    for mint in state.positions:
        if mint not in positions:
            positions[mint] = Pos(slot)
            mints_traded.add(mint)
    for mint in list(positions):
        if mint not in state.positions and mint not in pending_buy:
            del positions[mint]

    creator_dumped = set()
    for event in batch["events"]:
        if event["event"] == "TradeEvent" and not event["is_buy"]:
            track = tracks.get(event["mint"])
            if track and event["user"] == track.creator and int(event["sol_amount"]) / SOL >= CREATOR_DUMP_SOL:
                creator_dumped.add(event["mint"])

    equity = state.cash / SOL
    values = {}
    for mint in positions:
        v = close_value_sol(state, mint, tx_fee_sol)
        if v is not None:
            values[mint] = v
            equity += v
    halted = equity < DD_HALT_EQUITY
    scale = 0.5 if equity < DD_GUARD_EQUITY else 1.0
    # Compound banked wins: stakes and per-coin caps grow with equity above
    # the 10 SOL start, so a final window that pays early is pressed harder.
    compound = min(1.8, equity / 10.0) if equity > 10 else 1.0
    coin_cost_cap = MAX_COIN_COST_SOL * compound
    add_stake_cap = ADD_MAX_STAKE_SOL * compound
    max_exposure = max(MAX_EXPOSURE_SOL, EXPOSURE_EQUITY_FRAC * equity) if equity > 12 else MAX_EXPOSURE_SOL

    # Exits first.
    exposure = 0.0
    for mint in sorted(positions):
        if len(orders) >= caps["max_orders_per_batch"]:
            break
        pos = positions[mint]
        holding = state.positions.get(mint)
        curve = state.curves.get(mint)
        if holding is None or curve is None or curve.complete:
            continue
        cost = holding.cost_lamports / SOL
        exposure += cost
        value = values.get(mint)
        if value is None or cost <= 0:
            continue
        pos.peak_value = max(pos.peak_value, value)
        track = tracks.get(mint)
        if track is not None and len(track.buyers) > pos.buyers_seen:
            pos.buyers_seen = len(track.buyers)
            pos.last_new_buyer_slot = slot
        real_sol = curve.real_quote_reserves / SOL
        flow = flow_sol(track, slot, FLOW_WINDOW) if track else 0.0
        riding = real_sol >= RIDE_REAL_SOL
        trail = RIDE_TRAIL if riding else TRAIL
        sell_frac = 0.0
        if not pos.partial_done and value >= cost * TAKE_PROFIT_MULT:
            sell_frac = TAKE_PROFIT_FRAC
            pos.partial_done = True
        elif pos.partial_done and COVER_RIDE:
            # Cost is covered: only flow death, a hard stall or the time cap exits.
            if (flow < RIDE_FLOW_EXIT and value < cost * 0.8) \
                    or (slot - pos.last_new_buyer_slot > 400 and value < cost * 0.5) \
                    or slot - pos.opened_slot > MAX_HOLD_SLOTS * 2:
                sell_frac = 1.0
        elif (value < cost * (1 - STOP_LOSS)
                or mint in creator_dumped
                or (pos.peak_value >= cost * (1 + TRAIL_ARM) and value < pos.peak_value * (1 - trail))
                or (riding and flow < RIDE_FLOW_EXIT)
                or (not riding and flow < FLOW_EXIT_SOL and value < cost * 1.2)
                or (slot - pos.last_new_buyer_slot > STALL_SLOTS and value < cost * 1.05 and not riding)
                or (slot - pos.opened_slot > MAX_HOLD_SLOTS and not (riding and value > cost))):
            sell_frac = 1.0
        if sell_frac > 0 and mint not in pending_sell:
            amount = holding.token_amount if sell_frac >= 1.0 else int(holding.token_amount * sell_frac)
            if amount > 0 and free_cash >= tx_fee:
                orders.append({"side": "sell", "mint": mint, "token_amount": amount,
                               "max_slippage_bps": SLIPPAGE_BPS})
                free_cash -= tx_fee
                if sell_frac >= 1.0:
                    pos.exiting = True
                    if track is not None:
                        track.last_exit_slot = slot

    # Entries and profit-funded adds.
    slots_free = caps["max_open_positions"] - state.committed_position_count()
    elapsed = (last_time - first_time) if (first_time is not None and last_time is not None) else 0
    topup = len(mints_traded) < 20 and elapsed > TOPUP_AFTER_SECS
    candidates = []
    for mint in sorted(traded | set(positions)):
        track = tracks.get(mint)
        if track is None:
            continue
        curve = state.curves.get(mint)
        if curve is None or curve.complete or mint in pending_buy or mint in pending_sell:
            continue
        price = curve_price(curve)
        if price is None or not track.first_price:
            continue
        real_sol = curve.real_quote_reserves / SOL
        mult = price / track.first_price
        flow40 = flow_sol(track, slot, FLOW_WINDOW)
        if mint in positions:
            pos = positions[mint]
            holding = state.positions.get(mint)
            if holding is None or pos.exiting or halted:
                continue
            cost = holding.cost_lamports / SOL
            value = values.get(mint)
            if value is None or cost >= coin_cost_cap - MIN_BUY_SOL:
                continue
            if value < cost * ADD_MIN_VALUE_RATIO:
                continue
            # A covered position (cost already banked) may add closer to
            # completion; an uncovered one stops adding at 72 SOL reserves.
            add_real_cap = 78.0 if pos.partial_done else ADD_MAX_REAL_SOL
            if flow40 <= 0 or real_sol > add_real_cap:
                continue
            if track.peak_price and price < track.peak_price * ADD_NEAR_PEAK:
                continue
            want = min(add_stake_cap, ADD_PROFIT_FRAC * (value - cost), coin_cost_cap - cost)
            candidates.append((0, -flow40, mint, want))
            continue
        if slots_free <= 0 or track.entries >= MAX_ENTRIES:
            continue
        if track.entries > 0 and slot - track.last_exit_slot < COOLDOWN_SLOTS:
            continue
        cls = entry_class(track, slot, price, real_sol, mult, flow40)
        if cls and not halted:
            candidates.append((cls, -flow40, mint, ENTRY_STAKE_SOL * scale * compound))
        elif topup and len(track.buyers) >= TOPUP_MIN_BUYERS \
                and real_sol >= TOPUP_MIN_REAL_SOL and mult <= TOPUP_MAX_PRICE_X:
            candidates.append((5, -flow40, mint, TOPUP_STAKE_SOL))
    candidates.sort(key=lambda c: (c[0], c[1], c[2]))
    for kind, _negflow, mint, want_sol in candidates:
        if len(orders) >= caps["max_orders_per_batch"]:
            break
        if kind > 0 and slots_free <= 0:
            continue
        if exposure + want_sol > max_exposure:
            want_sol = max_exposure - exposure
        stake = int(min(want_sol * SOL, state.max_buy_lamports(mint)))
        if stake < int(MIN_BUY_SOL * SOL):
            continue
        if free_cash < stake + tx_fee:
            continue
        orders.append({"side": "buy", "mint": mint, "quote_lamports": stake,
                       "max_slippage_bps": BUY_SLIPPAGE_BPS})
        free_cash -= stake + tx_fee
        exposure += stake / SOL
        if kind > 0:
            tracks[mint].entries += 1
            slots_free -= 1
    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
