# Changes

## 1.0.0

In preparation, not released. The first version.

- An order or a close is confirmed when Bybit's live stream tells of its fills,
  not seconds later when the list of executions shows them. Without the stream
  everything works from the lists, as before. **The connector contacts two more
  addresses:** `stream.bybit.com` and `stream-demo.bybit.com`.
- Prices come from Bybit's live stream, without a request for each refresh. The
  list answers while the stream is down or silent. No new address: it is
  `stream.bybit.com` too, now also for demo accounts.
- The live stream now uses `connector-go`'s own package for it. When Bybit
  refuses its login or the connection (HTTP 401 or 403), the next try is after
  10 minutes.
- A search for an order asks for some of its lists at the same time. After a
  change of a stop loss or take profit the log is not read again.
- The trade history of the account could never be read: it asks for two years,
  week by week, and every attempt ran out of time and began again. It is now
  read in the background and kept, and does not hold up anything else.
  It asks for a day less than the two years that Bybit keeps, and starts where
  Bybit refuses older transactions.
- A refresh of the account asks Bybit for everything at the same time and takes
  as long as two answers, where it took six. Bars and orders waited behind it.
- An order was refused for an old price when the best prices had not changed for
  some seconds, which is normal in a quiet minute. A change of the volumes at
  the best prices now also shows that the price is current. A feed that stands still is found as before.
- Bybit can show the executions of an order seconds after the order. The
  connector waits up to 6 seconds for them after an order (4 before; 8 on a demo
  account once the order has ended), keeps those it has seen, and a
  search looks again for about 1.5 seconds (half a second before).
- The margin and the open volume of an order were written with 18 decimals. The
  platform reads at most 8 and dropped every answer about the account. They now
  have no zeros at the end, and amounts of money have at most 8 decimals.
