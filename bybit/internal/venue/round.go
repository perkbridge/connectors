package venue

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

// The platform refreshes an account with one call after another: the account,
// the quotes, the open orders, the positions, the deals and the balance
// operations. Each of them waits for an answer from Bybit, and everything else
// that the platform wants, such as bars, waits behind them. So the first call,
// [Connector.Account], starts a round: it asks for the rest at the same time,
// and the calls that follow take the answers.
//
// An answer is used once, and only when nothing was sent to Bybit since the
// round began that changes an order or a position. It is never older than the
// call for the account of the same refresh.

// roundAge is how long the answers of a round are used.
const roundAge = 5 * time.Second

// watchedFor is how long a round asks for a symbol after the last call for it:
// more than one reader of the platform asks, each for its own symbols.
const watchedFor = 30 * time.Second

type round struct {
	api   *client
	start time.Time
	// api.posted and api.created at the start
	posted, created int64

	symbols   []string
	quotes    *answer[[]connector.Quote]
	orders    *answer[connector.Book]
	positions *answer[[]connector.Position]
	log       *answer[struct{}]
}

// answer is what a request gives once done is closed.
type answer[T any] struct {
	done  chan struct{}
	value T
	err   error
}

func ask[T any](after <-chan struct{}, f func() (T, error)) *answer[T] {
	a := &answer[T]{done: make(chan struct{})}
	go func() {
		defer close(a.done)
		if after != nil {
			<-after
		}
		a.value, a.err = f()
	}()
	return a
}

func (a *answer[T]) wait(ctx context.Context) (T, error) {
	select {
	case <-a.done:
		return a.value, a.err
	case <-ctx.Done():
		var none T
		return none, ctx.Err()
	}
}

// begin starts a round. Its requests outlive the call that began it.
func (c *Connector) begin(ctx context.Context, api *client) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*roundAge)
	c.mu.Lock()
	defer c.mu.Unlock()
	r := &round{api: api, start: time.Now(), posted: api.posted.Load(), created: api.created.Load()}
	for s, at := range c.watched {
		if time.Since(at) > watchedFor {
			delete(c.watched, s)
			continue
		}
		r.symbols = append(r.symbols, s)
	}
	slices.Sort(r.symbols)
	_, r.symbols = api.prices.quotes(r.symbols)
	if len(r.symbols) > 0 {
		r.quotes = ask(nil, func() ([]connector.Quote, error) { return c.readQuotes(ctx, api, r.symbols) })
	}
	r.orders = ask(nil, func() (connector.Book, error) { return c.readOrders(ctx, api) })
	// After the orders: an order that is filled in between is then in one of the
	// two lists, never in neither.
	r.positions = ask(r.orders.done, func() ([]connector.Position, error) { return c.readPositions(ctx, api) })
	// Beside them: Bybit writes the log some seconds after a trade anyway. Not
	// while another read of it still runs.
	if len(api.log.busy) > 0 {
		r.log = ask(nil, func() (struct{}, error) {
			_, _, err := api.log.read(ctx, api, api.now(), 0, true)
			return struct{}{}, err
		})
	}
	c.round = r
	running := []<-chan struct{}{r.positions.done}
	if r.quotes != nil {
		running = append(running, r.quotes.done)
	}
	if r.log != nil {
		running = append(running, r.log.done)
	}
	go func() {
		defer cancel()
		for _, done := range running {
			<-done
		}
	}()
}

// current is the round whose answers may be used, or nil. The caller holds c.mu.
func (c *Connector) current(api *client) *round {
	if r := c.round; r != nil && r.api == api && r.posted == api.posted.Load() && time.Since(r.start) < roundAge {
		return r
	}
	return nil
}

// take returns an answer of the round and removes it from there, or nil.
func take[T any](c *Connector, api *client, of func(*round) **answer[T]) *answer[T] {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.current(api)
	if r == nil {
		return nil
	}
	a := of(r)
	got := *a
	*a = nil
	return got
}

// use waits for an answer that was taken, or reads when there is none. It also
// reads when the request of the round failed: that may be over. Not after a rate
// limit, which asks for a pause.
func use[T any](ctx context.Context, a *answer[T], read func() (T, error)) (T, error) {
	if a == nil {
		return read()
	}
	v, err := a.wait(ctx)
	var limit *connector.RateLimitedError
	if err == nil || errors.As(err, &limit) || ctx.Err() != nil {
		return v, err
	}
	return read()
}

// takePositions is take for the positions. They waited for the orders, so only a
// caller that took those gets them: a close asks for the positions alone, and
// must not wait for a list of orders.
func (c *Connector) takePositions(api *client) *answer[[]connector.Position] {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.current(api)
	if r == nil || r.orders != nil {
		return nil
	}
	a := r.positions
	r.positions = nil
	return a
}

// readOrdersNow reads the orders beside the round. Its positions are not used
// any more: they can be older.
func (c *Connector) readOrdersNow(ctx context.Context, api *client) (connector.Book, error) {
	c.mu.Lock()
	if r := c.round; r != nil {
		r.positions = nil
	}
	c.mu.Unlock()
	return c.readOrders(ctx, api)
}

// drop ends the use of a round.
func (c *Connector) drop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.round = nil
}

// watch remembers the symbols of a call for the next rounds.
func (c *Connector) watch(symbols []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.watched == nil {
		c.watched = map[string]time.Time{}
	}
	for _, s := range symbols {
		c.watched[s] = time.Now()
	}
}

// takeQuotes is take for the quotes, when the round asked for all the symbols.
func (c *Connector) takeQuotes(api *client, symbols []string) *answer[[]connector.Quote] {
	c.mu.Lock()
	r := c.current(api)
	known := r != nil && !slices.ContainsFunc(symbols, func(s string) bool { return !slices.Contains(r.symbols, s) })
	c.mu.Unlock()
	if !known {
		return nil
	}
	return take(c, api, func(r *round) **answer[[]connector.Quote] { return &r.quotes })
}

// logAge is how old the transaction log may be for a call of this refresh: read
// since the round began. Zero means that it has to be read now. It waits for a
// read of the round that still runs. A change of stops or a cancel since then
// does not matter: neither is a trade. A stop that triggers at once is found
// with the next refresh, as one that triggers later.
func (c *Connector) logAge(ctx context.Context, api *client) time.Duration {
	c.mu.Lock()
	r := c.round
	c.mu.Unlock()
	if r == nil || r.api != api || r.created != api.created.Load() || time.Since(r.start) >= roundAge {
		return 0
	}
	if r.log != nil {
		if _, err := r.log.wait(ctx); err != nil {
			return 0
		}
	}
	return time.Since(r.start) + 5*time.Millisecond // the log counts in whole milliseconds
}
