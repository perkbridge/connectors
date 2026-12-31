# Changes

## 1.0.0

In preparation, not released. The first version.

- Bybit can show the executions of an order seconds after the order. The
  connector waits up to 6 seconds for them after an order (4 before), and a
  search looks again for about 1.5 seconds (half a second before).
- Balance, equity, margin, profit, fees and balance operations have at most 8
  decimals. Bybit can give more, and the platform drops an answer that has them.
