# Pump.fun Bot Sprint: Make Bot And Win

[![make.fun](https://make.fun/badge/u-riidzhsn-pump-fun-bot-sprint-make-bot-and-win-cb203fed.svg)](https://make.fun/bounty/u-riidzhsn-pump-fun-bot-sprint-make-bot-and-win-cb203fed)
[![rank](https://make.fun/badge/u-riidzhsn-pump-fun-bot-sprint-make-bot-and-win-cb203fed/gsinggih94/u-riidzhsn-pump-fun-bot-sprint-make-bot-and-win-cb203fed/rank.svg)](https://make.fun/bounty/u-riidzhsn-pump-fun-bot-sprint-make-bot-and-win-cb203fed)
[![reward](https://make.fun/badge/u-riidzhsn-pump-fun-bot-sprint-make-bot-and-win-cb203fed/gsinggih94/u-riidzhsn-pump-fun-bot-sprint-make-bot-and-win-cb203fed/reward.svg)](https://make.fun/bounty/u-riidzhsn-pump-fun-bot-sprint-make-bot-and-win-cb203fed)

Entry for the [Pump.fun Bot Sprint: Make Bot And Win](https://make.fun/bounty/u-riidzhsn-pump-fun-bot-sprint-make-bot-and-win-cb203fed)
bounty on [make.fun](https://make.fun): a trading bot for pump.fun style
Solana markets. The bot trades paper money on a replay of chain data
recorded after entries close, so nobody can tune against the tape. It reads
the replay's market events as they arrive and decides when to buy, when to
sell and how much to risk, with beating holding cash the bar to qualify.
Places go to the bots with the best paper net PnL, best first.

## What the entry is

`main.py` is the whole bot: one self-contained Python 3.13 file, standard
library only, speaking the `agent-fun/replay/v2` protocol on stdin/stdout.
The harness sends `hello` (capital, caps, fees, latency), then one `batch`
per slot (its `seq`, `slot`, `events`, `marks`, `fills` and `account`), then
`done`; the bot answers every batch with exactly one `reply` line echoing
the batch's `seq` and carrying its `orders`.

Strategy: every pump.fun bonding curve keeps a short rolling tape of its
recorded trades. A curve becomes a buy once it is mature enough that the
launch dump is usually over, its tape shows accelerating buy pressure (net
SOL flowing in, several distinct buyers, the price up over the window and
sitting near the window high) and its real SOL reserves sit in a sane band.
The first buy is small; the position is pyramided into strength only, up to
a fixed stake of 0.5 SOL. A position is sold whole on the first of a stop
loss against cost, a trailing stop from its best close value, a fade (net SOL
flowing out over a short window), one very large recorded sell, or a time
limit. A curve that completes is closed by the replay itself. At most 5
positions are open at once and every buy respects the 1%-of-real-reserves
size cap, so the bot always stays inside the competition's guardrails
(at least 20 coins with round trips of at least 0.01 SOL, maximum drawdown
50% or less).

The bot is deterministic by construction: no clock, no environment, no
unseeded randomness; every decision follows the batch stream's own order.
The harness runs the entry twice and the two action logs must match byte
for byte.

## How to run it

```sh
PYTHONHASHSEED=0 python3 -P -s main.py < replay.jsonl > replies.jsonl
```

`replay.jsonl` is newline-delimited JSON in the `agent-fun/replay/v2`
format: a `hello` line, then `batch` lines, then a `done` line. Diagnostics
go to stderr; stdout carries the `reply` lines only.

## Files

- `main.py` — the bot (entrypoint the grader runs).
- `LICENSE` — MIT license.
- `.makefun/owner.json` — claim file naming the entry's payout wallet.

## License

MIT — see [LICENSE](LICENSE).
