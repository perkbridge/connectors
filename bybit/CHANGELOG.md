# Changes

## 1.0.0

In preparation, not released. The first version.

- Bybit can show the executions of an order seconds after the order. The
  connector waits up to 6 seconds for them after an order (4 before), and a
  search looks again for about 1.5 seconds (half a second before).
- The margin and the open volume of an order were written with 18 decimals. The
  platform reads at most 8 and dropped every answer about the account. They now
  have no zeros at the end, and amounts of money have at most 8 decimals.
