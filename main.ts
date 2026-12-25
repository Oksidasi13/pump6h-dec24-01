// SPDX-License-Identifier: MIT
// Early-momentum paper bot for the pump.fun 6-hour replay.
//
// Idea, from studying the dev window: most new curves die, and chasing a coin
// that has already pumped hard usually means buying someone else's exit. The
// entries that held up were very young coins where (a) the first buy was
// small, so no single loaded wallet is waiting to dump, (b) recent flow is
// overwhelmingly buys, and (c) the price has only just started moving. This
// bot buys a small clip of those, takes half off into strength, trails the
// rest, and cuts losers quickly. Separately it keeps a slow drip of tiny
// immediate flips on liquid coins so the 20-coin round-trip guardrail is met
// even in a quiet window. Everything is a pure function of the event stream:
// no clock, no randomness, no network.

import { runBot, type OrderInput } from './vendor/makefun-bot.ts';

// Price of a fresh curve, used to express every later price as a multiple.
const FRESH_PRICE = 30e9 / 1073e12;
const FLOW_WINDOW = 900; // slots of trade flow kept per coin

// Entry filters for a momentum clip.
const MAX_AGE = 600; // slots since creation (~4 minutes)
const MIN_REAL = 1.0; // SOL of real reserve: enough that the size cap allows a real clip
const MAX_REAL = 14;
const MIN_X = 1.03; // price multiple vs fresh: moving, but not yet pumped
const MAX_X = 1.55;
const MIN_BUY_SHARE = 0.78; // buys as a share of recent SOL flow
const MIN_BUY_FLOW = 1.2; // SOL bought inside the flow window
const MAX_FIRST_BUY = 1.2; // SOL; a huge first buy means a loaded dumper
const CLIP = 0.08; // SOL target clip (the 1%-of-reserve cap usually binds first)

// Exit rules, as multiples of cost.
const TAKE_HALF_AT = 1.5;
const TAKE_ALL_AT = 2.8;
const TRAIL = 0.16; // sell if price falls this far below its post-entry peak
const STOP = 0.28;
const MAX_HOLD = 4000; // slots
const MAX_IDLE = 800; // slots without a trade on the coin

// Guardrail drip: tiny flips on liquid coins, paced across the window.
const FLIP_SIZE = 0.0115;
const FLIP_MIN_REAL = 14;
const FLIP_MIN_TRADES = 25;

interface Coin {
  born: number;
  lastTrade: number;
  trades: number;
  firstBuy: number;
  flow: { slot: number; sol: number }[];
  touched: boolean; // already bought (or flipped) once: never again
}

interface Held {
  since: number;
  peakX: number;
  halved: boolean;
  flip: boolean;
}

const coins = new Map<string, Coin>();
const held = new Map<string, Held>();
const boughtSol = new Map<string, number>();
const finished = new Set<string>(); // mints with a completed >=0.01 SOL round trip
let firstSlot = -1;

function priceX(curve: { virtual_quote_reserves: bigint; virtual_token_reserves: bigint }): number {
  return Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves) / FRESH_PRICE;
}

await runBot({
  onBatch(state, batch) {
    const slot = batch.slot;
    if (firstSlot < 0) firstSlot = slot;
    const elapsed = slot - firstSlot;

    for (const fill of batch.fills) {
      if (fill.status !== 'filled') continue;
      if (fill.side === 'buy') {
        boughtSol.set(fill.mint, (boughtSol.get(fill.mint) ?? 0) + Number(fill.quote_lamports) / 1e9);
        if (!held.has(fill.mint)) held.set(fill.mint, { since: slot, peakX: 0, halved: false, flip: false });
      } else if (!state.positions.has(fill.mint)) {
        if ((boughtSol.get(fill.mint) ?? 0) >= 0.01) finished.add(fill.mint);
        held.delete(fill.mint);
      }
    }

    const active = new Set<string>();
    for (const event of batch.events) {
      let coin = coins.get(event.mint);
      if (!coin) {
        coin = { born: slot, lastTrade: slot, trades: 0, firstBuy: 0, flow: [], touched: false };
        coins.set(event.mint, coin);
      }
      if (event.event === 'CreateEvent') coin.born = slot;
      if (event.event === 'TradeEvent') {
        coin.trades += 1;
        coin.lastTrade = slot;
        const sol = Number(event.sol_amount) / 1e9;
        coin.flow.push({ slot, sol: event.is_buy ? sol : -sol });
        if (event.is_buy && coin.firstBuy === 0) coin.firstBuy = sol;
        active.add(event.mint);
      }
    }

    const orders: OrderInput[] = [];
    const pendingBuy = new Set<string>();
    const pendingSell = new Set<string>();
    for (const pending of state.pending.values()) {
      (pending.order.side === 'buy' ? pendingBuy : pendingSell).add(pending.order.mint);
    }

    // Exits first: they free position slots for fresh entries.
    for (const [mint, position] of state.positions) {
      const curve = state.curves.get(mint);
      if (!curve || curve.complete || pendingSell.has(mint)) continue;
      const info = held.get(mint) ?? { since: slot, peakX: 0, halved: false, flip: false };
      held.set(mint, info);
      const x = priceX(curve);
      if (x > info.peakX) info.peakX = x;
      const tokens = position.token_amount;
      const gross =
        (Number(tokens) * Number(curve.virtual_quote_reserves)) /
        (Number(curve.virtual_token_reserves) + Number(tokens)) /
        1e9;
      const ret = gross * 0.9875 / (Number(position.cost_lamports) / 1e9 || 1);
      const coin = coins.get(mint);
      const idle = coin ? slot - coin.lastTrade : 0;

      let fraction = 0;
      if (info.flip) fraction = 1; // guardrail flips leave immediately
      else if (ret >= TAKE_ALL_AT) fraction = 1;
      else if (!info.halved && ret >= TAKE_HALF_AT) fraction = 0.5;
      else if (info.peakX > 0 && x <= info.peakX * (1 - TRAIL) && slot - info.since > 120) fraction = 1;
      else if (ret <= 1 - STOP) fraction = 1;
      else if (slot - info.since > MAX_HOLD) fraction = 1;
      else if (idle > MAX_IDLE && slot - info.since > 600) fraction = 1;
      if (fraction === 0 || orders.length >= 14) continue;

      let amount = fraction >= 1 ? tokens : tokens / 2n;
      // Never ask the curve for more SOL than it really holds; a drained
      // curve rejects the whole sell, so shave the size to fit the reserve.
      const real = Number(curve.real_quote_reserves);
      const vq = Number(curve.virtual_quote_reserves);
      const vt = Number(curve.virtual_token_reserves);
      const budget = real * 0.88;
      if (budget <= 0) continue;
      if (vq > budget) {
        const fits = BigInt(Math.floor((budget * vt) / (vq - budget)));
        if (amount > fits) amount = fits;
      }
      if (amount <= 0n) continue;
      orders.push({ side: 'sell', mint, token_amount: amount, max_slippage_bps: 2500 });
      if (fraction < 1) info.halved = true;
    }

    // Entries: score this slot's traded coins, take the best that fit.
    let committed = state.committedPositionCount();
    let free = Number(state.freeCashLamports()) / 1e9;
    // Pace the guardrail flips: aim for a few completed round trips early,
    // then let the target grow slowly so flips never crowd out momentum clips.
    const tripTarget = Math.min(26, 5 + elapsed / 2400);
    const behindOnTrips = finished.size + committed < tripTarget;

    const candidates: { mint: string; score: number; size: number; flip: boolean }[] = [];
    for (const mint of active) {
      const coin = coins.get(mint)!;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete || coin.touched) continue;
      if (state.positions.has(mint) || pendingBuy.has(mint)) continue;
      const real = Number(curve.real_quote_reserves) / 1e9;
      const x = priceX(curve);
      while (coin.flow.length > 0 && coin.flow[0].slot < slot - FLOW_WINDOW) coin.flow.shift();
      let buys = 0;
      let sells = 0;
      for (const entry of coin.flow) {
        if (entry.sol > 0) buys += entry.sol;
        else sells -= entry.sol;
      }
      const buyShare = buys + sells > 0 ? buys / (buys + sells) : 0;

      const momentum =
        slot - coin.born <= MAX_AGE &&
        real >= MIN_REAL &&
        real <= MAX_REAL &&
        x >= MIN_X &&
        x <= MAX_X &&
        buyShare >= MIN_BUY_SHARE &&
        buys >= MIN_BUY_FLOW &&
        coin.trades >= 8 &&
        coin.firstBuy > 0 &&
        coin.firstBuy <= MAX_FIRST_BUY;
      const flip = !momentum && behindOnTrips && real >= FLIP_MIN_REAL && coin.trades >= FLIP_MIN_TRADES;
      if (!momentum && !flip) continue;

      const size = Math.min(real * 0.0098, flip ? FLIP_SIZE : CLIP);
      if (size < 0.0105) continue;
      const score = flip ? Math.min(real, 60) / 1000 : buyShare * 2 + Math.min(buys, 10) / 10 - Math.max(0, x - 1.3);
      candidates.push({ mint, score, size, flip });
    }
    candidates.sort((a, b) => b.score - a.score);

    for (const candidate of candidates) {
      if (committed >= state.hello.caps.max_open_positions || orders.length >= 14) break;
      if (free < candidate.size + 0.001) break;
      orders.push({
        side: 'buy',
        mint: candidate.mint,
        quote_lamports: BigInt(Math.floor(candidate.size * 1e9)),
        max_slippage_bps: 1800,
      });
      coins.get(candidate.mint)!.touched = true;
      held.set(candidate.mint, { since: slot, peakX: 0, halved: false, flip: candidate.flip });
      committed += 1;
      free -= candidate.size + 0.0002;
    }
    return orders;
  },
});
