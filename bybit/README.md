# Bybit

PerkBridge's connector to **USDT perpetual futures at Bybit**, for unified
trading accounts, over [Bybit's v5 API](https://bybit-exchange.github.io/docs/v5/intro).
It is not made or endorsed by Bybit.

**State: tested against a fake broker only.** No version is released yet.

## What it does

- Market, limit and stop orders; changing and cancelling them.
- Stop loss and take profit for the whole position, held at Bybit.
- Positions, balance, trades with their profit and fees, funding, transfers, bars.

Not included: spot, inverse, USDC and dated contracts, options, stop-limit
orders, hedge mode, portfolio margin. It never changes leverage, margin mode or
position mode. A position in a dated USDT contract, or in one that is not fully
trading, is shown and can be closed; no new one can be opened. Bybit itself refuses every
order of a contract while its opening auction runs before the launch.

## Where you can use it

Bybit does not offer perpetual futures to customers in the EU and in some other
countries, and it refuses requests from some of them. The connector uses
`api.bybit.com` (real accounts) or `api-demo.bybit.com` (Demo Trading), nothing
else.

## Set up the account and the key

1. Use a **unified trading account** in **one-way mode**, with cross or isolated
   margin. Set the leverage at Bybit. Hedge mode is not supported: positions
   of it are shown, can be closed and can get stops, nothing else; the trades of
   a short one are listed under the symbol. Hedge mode on one symbol
   alone is only found when that symbol has a position; Bybit refuses orders on
   it.
2. Create an API key with **Contract: Orders and Positions** and read-write
   access. **Nothing under Wallet, Earn, or any other group that moves money**:
   with such a right the connector only closes positions.
3. **Bind the key to the address of your server.** A key without an address
   expires after some time.
4. For Demo Trading, switch to Demo Trading at Bybit first and create the key
   there. It is an account of its own with its own UID.
5. Enter the UID (in Bybit under your profile), the key and its secret. The
   connector compares the UID with the key's account, except in Demo Trading when
   Bybit does not tell it.

Use the account for PerkBridge and your own manual trades, not for a second bot
that trades the same symbols: Bybit has one position per symbol, and everybody's
orders add to it.

## Good to know

- **Balance and equity are those of the USDT** in the account. Other coins that
  serve as collateral are not counted.
- A market order fills within Bybit's own price limit. The part that finds no
  counterpart is cancelled, and the order counts as partly filled.
- At most 10 stop orders per symbol can wait (a limit of Bybit).
- The smallest order is also a value (usually 5 USDT). Bybit refuses less.
- Trailing stops and stops for a part of the position that you set at Bybit stay
  as they are, and the platform does not show them.
- Orders are searched back for 5 days. An order whose answer was lost longer ago
  than that stays "unknown".
- Bybit can show an order as filled seconds before its lists show the executions.
  Its live stream (`stream.bybit.com`, `stream-demo.bybit.com`) tells of them at
  once, so the connector listens to it. While the stream is down, the connector
  waits up to 6 seconds for the lists after an order (8 on a demo account,
  which is slower), and then says that the result is uncertain. A search for an order looks again for about 1.5 seconds
  only, or for 4 seconds after the stream said that the order is over. The platform asks again by itself in both cases.
- A request, also a close, is good for 5 seconds on Bybit's clock. One that is
  held up longer is refused instead of done late.
- Changing one stop of a position sends the other one again with its old price.
  Both are triggered by the last price then, also one that you set at Bybit to
  the mark price.
- A trade that Bybit writes into its transaction log more than 30 minutes late
  is found by a second look at the last 24 hours, every 10 minutes or so. One
  that is later than a day is found after the next start.
- Prices come from Bybit's live stream (`stream.bybit.com`, which Demo Trading
  uses too) for up to 50 symbols that somebody asked for in the last 10 minutes.
  The list of prices answers the first question for a symbol, and whenever the
  stream is down or has said nothing about the symbol for 4 seconds.
- Bybit does not tell when a price changed. The time of a quote is when the
  connector last saw a change of the best prices or of the volumes at them. A market order to open is refused while that is
  longer ago than the account's limit for the age of a quote; closing works.
- The whole trade history (up to two years) is read in the background when
  somebody asks for it. The first answer is an error that says so; after about
  15 seconds it is there. The platform takes at most 10,000 trades.
  When Bybit refuses older transactions, the history starts up to a week after
  the oldest it has.
- After a start the connector reads the transaction log back to the beginning of
  the month, in steps. With thousands of trades this takes some seconds, and new
  positions wait for it.
- The connector asks at most 20 times a second. Bybit allows 120 per server
  address, so keep it to 5 accounts per address. More than one has not been
  tried.

## Not verified yet

These points rest on Bybit's documents or were left open there. They are checked
with a demo account before the first release:

- whether a demo key can be asked for its rights and its UID;
- that `tradeId` in the transaction log is the `execId` of the execution;
- how a trade that turns a position appears in the transaction log;
- how fast an order, its executions and its log line show. On 2026-12-31 a demo
  account did not agree with itself within the first search after an order;
- that the live stream of a demo account tells of an execution at once, and with
  the same `execId` as the list. With another id the first order is
  confirmed with the id of the stream; the connector then notices and confirms
  from the lists, as slowly as without the stream;
- that the live stream of prices repeats an unchanged price every 3 seconds also
  in a quiet market, and for demo accounts shows the prices that their orders
  fill at. Without the repeats the connector asks the list, as before;
- that `openTime` of a position changes only when it is opened again;
- the code for "position mode does not match" and for changes that change nothing;
- that lines of a liquidation or of automatic deleveraging have all fields. One
  that has not stops the reading of trades, and with it new positions;
- what Bybit does with a close above the largest market order: its documents say
  that it splits it. The parts may have other references;
- that Bybit does not change a line of the transaction log later. A changed line
  would count twice until the next start;
- how an order that closes "the whole position" looks (volume 0). The connector
  leaves it out of the open orders;
- the numbers of three contracts against Bybit's own page.

## Tests

`internal/venue/fake_test.go` translates Bybit's API to the
[test kit](../testkit)'s broker. `go test ./...` needs no account and no key.
