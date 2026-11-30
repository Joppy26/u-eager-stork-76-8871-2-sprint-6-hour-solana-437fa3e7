// Sprint Sniper v2: buy memecoin curves EARLY and sell the first pop.
//
// What the dev data says (128k events, 1,222 coins, analysed before writing):
//   - A coin bought the moment its real SOL reserve first passes ~1 SOL is up
//     a median +18% five trades later and +25% twenty trades later, with 83%
//     of coins positive at +5 trades. The edge is in the first trades.
//   - Held to the end of the window the same coins are down a median -14%:
//     every coin pumps, then dumps. The exit, not the entry, decides the PnL.
//   - Buying after a 24-trade momentum confirmation (v1) buys the top: v1
//     lost -1.39 SOL at a 24% win rate. Chasing is dead; earliness wins.
//   - A +15% take-profit / -10% stop-loss inside 15 trades hits the profit
//     target first on 64% of coins, the stop first on 17%.
// So: enter as soon as the harness size cap allows a real stake (1% of real
// reserve, so a 0.01 SOL buy needs 1 SOL of reserve), on buy-dominated early
// flow, one entry per coin, and exit on take-profit, stop-loss, a trailing
// stop once up 10%, or a trade-count time limit. Stakes stay small while the
// curve is young (the cap forces that) and grow to STAKE as the reserve does.
// Orders are batched per slot: entries and exits are decided once per batch
// from that slot's events, never more than the per-batch order cap.
// Deterministic: no clock, no randomness, iteration only over
// insertion-ordered maps fed by the batch stream.

import { LAMPORTS_PER_SOL, runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const SOL = LAMPORTS_PER_SOL;

// ---- entry ---------------------------------------------------------------
const MIN_BUY = SOL / 100n; // 0.01 SOL: smallest buy worth sending (also the guardrail floor)
const STAKE = (SOL * 5n) / 100n; // 0.05 SOL: largest single buy
const MIN_TRADES = 2; // trades seen on the curve before an entry
const FLOW_WINDOW = 10; // recent trades checked for buy-dominated flow
const MIN_RQ_SOL = 0.5; // real SOL reserve at entry, lower bound
const MAX_RQ_SOL = 85; // real SOL reserve at entry, upper bound (near completion)
const BUY_SLIP_BPS = 1000;
const SELL_SLIP_BPS = 10_000;

// ---- exits ---------------------------------------------------------------
const TAKE_PROFIT = 1.2; // sell at 120% of cost
const STOP_LOSS = 0.9; // sell at 90% of cost
const TRAIL_ARM = 1.1; // trailing stop arms once the mark is 10% above cost
const TRAIL = 0.9; // sell when the mark falls to 90% of its peak
const MAX_HOLD_TRADES = 30; // sell after this many trades on the curve since entry

interface TapeTrade {
  price: number; // SOL per token, from virtual reserves after the trade
  isBuy: boolean;
  sol: number; // SOL size of the trade
}

interface CurveTape {
  trades: TapeTrade[];
  lastPrice: number;
}

interface Held {
  peak: number; // best mark value (lamports) seen while holding
  entryTrades: number; // trades on the curve when the buy was decided
}

const tapes = new Map<Pubkey, CurveTape>();
const held = new Map<Pubkey, Held>();
const entered = new Set<Pubkey>();

function priceOf(curve: { virtual_token_reserves: bigint; virtual_quote_reserves: bigint }): number {
  if (curve.virtual_token_reserves === 0n) return 0;
  return Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
}

await runBot({
  onBatch(state, batch: Batch): OrderInput[] {
    const { caps } = state.hello;
    const tx = state.txFeeLamports();
    const orders: OrderInput[] = [];
    let free = state.freeCashLamports();
    let slots = caps.max_open_positions - state.committedPositionCount();

    // Fold this batch's trades into each curve's tape.
    for (const e of batch.events) {
      if (e.event === 'TradeEvent') {
        let tape = tapes.get(e.mint);
        if (tape === undefined) {
          tape = { trades: [], lastPrice: 0 };
          tapes.set(e.mint, tape);
        }
        const p = Number(BigInt(e.virtual_quote_reserves)) / Number(BigInt(e.virtual_token_reserves));
        tape.trades.push({ price: p, isBuy: e.is_buy, sol: Number(BigInt(e.sol_amount)) / 1e9 });
        tape.lastPrice = p;
      } else if (e.event === 'CompleteEvent') {
        tapes.delete(e.mint);
        held.delete(e.mint);
      }
    }

    // ---- exits first: free slots and cash before deciding new entries ----
    for (const [mint, pos] of state.positions) {
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const cost = Number(pos.cost_lamports);
      if (cost <= 0) continue;
      const value = Number(pos.token_amount) * priceOf(curve);
      if (value <= 0) continue;
      const tape = tapes.get(mint);
      const tradesNow = tape === undefined ? 0 : tape.trades.length;
      let h = held.get(mint);
      if (h === undefined) {
        h = { peak: value, entryTrades: tradesNow };
        held.set(mint, h);
      }
      if (value > h.peak) h.peak = value;
      const tpHit = value >= cost * TAKE_PROFIT;
      const slHit = value <= cost * STOP_LOSS;
      const trailHit = h.peak >= cost * TRAIL_ARM && value <= h.peak * TRAIL;
      const timeHit = tradesNow - h.entryTrades >= MAX_HOLD_TRADES;
      if (tpHit || slHit || trailHit || timeHit) {
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIP_BPS });
        held.delete(mint);
        slots += 1;
      }
    }

    // ---- entries: scan the batch's curves in event order, earliest first ----
    if (slots > 0) {
      const seen = new Set<Pubkey>();
      for (const e of batch.events) {
        if (orders.length >= caps.max_orders_per_batch || slots <= 0) break;
        if (!seen.has(e.mint)) seen.add(e.mint);
        else continue;
        if (entered.has(e.mint)) continue;
        if (state.positions.has(e.mint)) continue;
        let buyPending = false;
        for (const p of state.pending.values()) {
          if (p.order.side === 'buy' && p.order.mint === e.mint) { buyPending = true; break; }
        }
        if (buyPending) continue;
        const curve = state.curves.get(e.mint);
        if (curve === undefined || curve.complete) continue;
        const rqSol = Number(curve.real_quote_reserves) / 1e9;
        if (rqSol < MIN_RQ_SOL || rqSol > MAX_RQ_SOL) continue;
        const cap = state.maxBuyLamports(e.mint);
        if (cap < MIN_BUY) continue;
        const tape = tapes.get(e.mint);
        if (tape === undefined || tape.trades.length < MIN_TRADES) continue;
        // Buy-dominated recent flow: net SOL over the last few trades positive.
        const recent = tape.trades.slice(-FLOW_WINDOW);
        let net = 0;
        for (const t of recent) net += t.isBuy ? t.sol : -t.sol;
        if (net <= 0) continue;
        const amount = cap < STAKE ? cap : STAKE;
        if (free < amount + tx) continue;
        orders.push({ side: 'buy', mint: e.mint, quote_lamports: amount, max_slippage_bps: BUY_SLIP_BPS });
        entered.add(e.mint);
        free -= amount + tx;
        slots -= 1;
      }
    }

    return orders;
  },
});
