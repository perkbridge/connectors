// Package testkit tests a connector without its broker. [Broker] is a futures
// account in memory, [Server] puts it behind HTTP with faults, and [Run] runs
// the rules that every connector of this repository must keep.
//
// A connector's own tests translate the broker's API to [Broker]: that
// translation is the only part to write per broker.
package testkit

import (
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

// Instrument is a contract of the fake broker.
type Instrument struct {
	Symbol, Base, Quote  string
	Tick, Step, Min, Max connector.Decimal
	Bid, Ask             connector.Decimal
}

// Refusal is why the broker refuses a request at once; nothing is live then.
type Refusal string

func (r Refusal) Error() string { return string(r) }

// Refusals.
const (
	UnknownSymbol Refusal = "unknown symbol"
	BadVolume     Refusal = "invalid volume"
	BadPrice      Refusal = "invalid price"
	BadStops      Refusal = "invalid stop loss or take profit"
	NoMoney       Refusal = "not enough money"
	Duplicate     Refusal = "duplicate reference"
	NothingToCut  Refusal = "reduce-only order without a position to reduce"
	NoSuchOrder   Refusal = "no such open order"
	NoSuchPos     Refusal = "no such position"
	NoChange      Refusal = "nothing to change"
	NoSuchType    Refusal = "unknown order type or time in force"
	ReadOnlyKey   Refusal = "the key may only read"
)

// Order is an order as the broker keeps it. IOC and FOK are about the order
// itself: a stop that the broker calls IOC, for the market order it becomes, is
// GTC here.
type Order struct {
	ID, Reference, Symbol string
	Side                  connector.Side
	Kind                  connector.OrderKind   // Market, Limit or Stop (a stop becomes a market order)
	TIF                   connector.TimeInForce // GTC (also when empty), IOC or FOK
	Volume                connector.Decimal
	Price                 *connector.Decimal // a limit's price or a stop's trigger
	SL, TP                *connector.Decimal // for the whole position once it fills
	ReduceOnly            bool
	// State is Working while the order rests, also after a part filled. An order
	// that ended with a part of its volume is Cancelled and has Fills.
	State            connector.OrderState
	Reason           string // of a refusal after the order was received
	Created, Updated time.Time
	Fills            []Fill
}

// Filled is the volume filled so far.
func (o Order) Filled() connector.Decimal {
	var sum connector.Decimal
	for _, f := range o.Fills {
		sum = add(sum, f.Volume)
	}
	return sum
}

// Open is the volume that has not filled.
func (o Order) Open() connector.Decimal { return add(o.Volume, o.Filled().Neg()) }

// Fill is one execution.
type Fill struct {
	ID, OrderID, Reference, Symbol string
	Side                           connector.Side
	Volume, Price                  connector.Decimal
	Closed                         connector.Decimal // how much of Volume reduced a position
	Profit                         connector.Decimal // of the closed part, before fees
	Fee                            connector.Decimal // a cost is positive
	Time                           time.Time
}

// Position is the position of a symbol.
type Position struct {
	Symbol        string
	Side          connector.Side
	Volume, Price connector.Decimal
	SL, TP        *connector.Decimal
	Opened        time.Time
}

// Movement is money that moved without a trade. Amount is signed.
type Movement struct {
	ID     string
	Kind   connector.BalanceOpKind
	Symbol string // of a funding fee
	Amount connector.Decimal
	Time   time.Time
}

// Key is what the login's key may do, and how the account is set up.
type Key struct {
	Withdraw bool // it can take money out
	ReadOnly bool
	Hedge    bool // the account keeps two positions per symbol: not supported
}

// Options of a [Broker].
type Options struct {
	Instruments []Instrument
	Balance     connector.Decimal
	// ForgetAfter is how long an order that ended without a fill is kept.
	ForgetAfter time.Duration
}

// Broker is an account at a futures exchange with one position per symbol. It
// is safe for concurrent use. Its history starts 30 days ago.
type Broker struct {
	opt     Options
	started time.Time

	mu        sync.Mutex
	drift     time.Duration
	last      int
	key       Key
	balance   connector.Decimal
	orders    []*Order
	fills     []Fill
	positions map[string]*Position
	moves     []Movement

	fillNext   *connector.Decimal
	splitNext  int
	reuse      bool
	refuseNext string
	holdNext   int
	held       []*heldOrder
}

type heldOrder struct {
	o     *Order
	reads int
}

// NewBroker returns an account without positions.
func NewBroker(o Options) *Broker {
	if o.ForgetAfter == 0 {
		o.ForgetAfter = 24 * time.Hour
	}
	return &Broker{opt: o, balance: o.Balance, started: time.Now().AddDate(0, 0, -30), positions: map[string]*Position{}}
}

// Now is the broker's clock.
func (b *Broker) Now() time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.now()
}

func (b *Broker) now() time.Time { return time.Now().Add(b.drift) }

// Drift puts the broker's clock ahead of ours, or behind it.
func (b *Broker) Drift(d time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.drift = d
}

// SetKey changes what the key may do.
func (b *Broker) SetKey(k Key) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.key = k
}

// Key says what the key may do.
func (b *Broker) Key() Key {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.key
}

// FillNext lets the next order that fills do so with this volume only. The rest
// of a limit order goes on resting; that of any other order, and of one that only
// reduces, is cancelled.
func (b *Broker) FillNext(volume connector.Decimal) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fillNext = &volume
}

// SplitNext lets the next order that fills do so in this many parts, each at a
// worse price.
func (b *Broker) SplitNext(parts int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.splitNext = parts
}

// FillPart fills a part of a resting order, which goes on resting.
func (b *Broker) FillPart(reference string, volume connector.Decimal) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, o := range b.orders {
		if o.Reference == reference && o.State == connector.StateWorking && volume.Cmp(o.Open()) < 0 {
			b.fill(o, volume, *o.Price)
			return nil
		}
	}
	return NoSuchOrder
}

// ReuseReferences accepts a reference again once its first order is finished,
// as some brokers do.
func (b *Broker) ReuseReferences() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reuse = true
}

// RefuseNext receives the next order without complaint and refuses it after.
func (b *Broker) RefuseNext(reason string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refuseNext = reason
}

// HoldNext receives the next order but looks at it only after this many reads
// of the account: "received" is not "placed". Until then no read shows it.
func (b *Broker) HoldNext(reads int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.holdNext = reads
}

// Release looks at every held order now.
func (b *Broker) Release() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, h := range b.held {
		h.reads = 0
	}
	b.look()
}

// Age makes everything that happened so far older.
func (b *Broker) Age(d time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, o := range b.orders {
		o.Created, o.Updated = o.Created.Add(-d), o.Updated.Add(-d)
		for i := range o.Fills {
			o.Fills[i].Time = o.Fills[i].Time.Add(-d)
		}
	}
	for i := range b.fills {
		b.fills[i].Time = b.fills[i].Time.Add(-d)
	}
	for i := range b.moves {
		b.moves[i].Time = b.moves[i].Time.Add(-d)
	}
	for _, p := range b.positions {
		p.Opened = p.Opened.Add(-d)
	}
}

// ForgetOrders drops every finished order. The fills stay, as at a real broker.
func (b *Broker) ForgetOrders() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.orders = slices.DeleteFunc(b.orders, func(o *Order) bool { return o.State != connector.StateWorking })
}

// Instruments with their current prices.
func (b *Broker) Instruments() []Instrument {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.opt.Instruments)
}

// SetPrice moves the market, which fills and triggers what it reaches.
func (b *Broker) SetPrice(symbol string, bid, ask connector.Decimal) {
	b.mu.Lock()
	defer b.mu.Unlock()
	in := b.instrument(symbol)
	if in == nil {
		panic("testkit: unknown symbol " + symbol)
	}
	in.Bid, in.Ask = bid, ask
	for _, o := range slices.Clone(b.orders) {
		if o.State == connector.StateWorking && o.Symbol == symbol && !b.isHeld(o) {
			b.match(o, in)
		}
	}
	if p := b.positions[symbol]; p != nil {
		price, long := in.Bid, p.Side == connector.Buy
		if !long {
			price = in.Ask
		}
		hit := func(level *connector.Decimal, below bool) bool {
			return level != nil && (below && price.Cmp(*level) <= 0 || !below && price.Cmp(*level) >= 0)
		}
		if hit(p.SL, long) || hit(p.TP, !long) {
			o := b.newOrder(Order{Symbol: symbol, Side: opposite(p.Side), Kind: connector.Market, Volume: p.Volume, ReduceOnly: true})
			b.match(o, in)
		}
	}
}

// Move books money that moved without a trade.
func (b *Broker) Move(kind connector.BalanceOpKind, symbol string, amount connector.Decimal) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.moves = append(b.moves, Movement{ID: b.next("M"), Kind: kind, Symbol: symbol, Amount: amount, Time: b.now()})
	b.balance = add(b.balance, amount)
}

// Submit receives an order. ID, State, times and Fills are the broker's.
func (b *Broker) Submit(o Order) (Order, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.key.ReadOnly {
		return Order{}, ReadOnlyKey
	}
	in := b.instrument(o.Symbol)
	if in == nil {
		return Order{}, UnknownSymbol
	}
	if !slices.Contains([]connector.OrderKind{connector.Market, connector.Limit, connector.Stop}, o.Kind) ||
		!slices.Contains([]connector.TimeInForce{"", connector.GTC, connector.IOC, connector.FOK}, o.TIF) {
		return Order{}, NoSuchType
	}
	if o.Reference != "" && slices.ContainsFunc(b.orders, func(x *Order) bool {
		return x.Reference == o.Reference && (!b.reuse || x.State == connector.StateWorking)
	}) {
		return Order{}, Duplicate
	}
	if o.Volume.Cmp(in.Min) < 0 || o.Volume.Cmp(in.Max) > 0 || !multiple(o.Volume, in.Step) {
		return Order{}, BadVolume
	}
	price := in.Ask
	if o.Side == connector.Sell {
		price = in.Bid
	}
	if o.Kind != connector.Market {
		if o.Price == nil || o.Price.Sign() <= 0 || !multiple(*o.Price, in.Tick) {
			return Order{}, BadPrice
		}
		if above := o.Price.Cmp(price) > 0; o.Kind == connector.Stop && above != (o.Side == connector.Buy) {
			return Order{}, BadPrice // it would trigger at once
		}
		price = *o.Price
	}
	if !stopsFit(o.Side, price, o.SL, o.TP) || !onTick(in, o.SL) || !onTick(in, o.TP) {
		return Order{}, BadStops
	}
	if p := b.positions[o.Symbol]; o.ReduceOnly && (p == nil || p.Side == o.Side) {
		return Order{}, NothingToCut
	}
	if !o.ReduceOnly && mul(o.Volume, price).Cmp(mul(b.balance, connector.DecimalFromInt(10))) > 0 {
		return Order{}, NoMoney
	}
	n := b.newOrder(o)
	if b.holdNext > 0 {
		b.held = append(b.held, &heldOrder{n, b.holdNext})
		b.holdNext = 0
		return n.copy(), nil
	}
	b.process(n)
	return n.copy(), nil
}

func (b *Broker) process(o *Order) {
	if b.refuseNext != "" {
		o.State, o.Reason, o.Updated = connector.StateRejected, b.refuseNext, b.now()
		b.refuseNext = ""
		return
	}
	b.match(o, b.instrument(o.Symbol))
	if o.State == connector.StateWorking && (o.TIF == connector.IOC || o.TIF == connector.FOK) {
		b.end(o, connector.StateCancelled)
	}
}

// match fills o as far as the market reaches it.
func (b *Broker) match(o *Order, in *Instrument) {
	price, buy := in.Bid, o.Side == connector.Buy
	if buy {
		price = in.Ask
	}
	switch o.Kind {
	case connector.Limit:
		if buy && price.Cmp(*o.Price) > 0 || !buy && price.Cmp(*o.Price) < 0 {
			return
		}
	case connector.Stop:
		if buy && price.Cmp(*o.Price) < 0 || !buy && price.Cmp(*o.Price) > 0 {
			return
		}
	}
	volume := o.Open()
	if p := b.positions[o.Symbol]; o.ReduceOnly {
		if p == nil || p.Side == o.Side {
			b.end(o, connector.StateCancelled)
			return
		}
		if p.Volume.Cmp(volume) < 0 {
			volume = p.Volume
		}
	}
	if b.fillNext != nil {
		if b.fillNext.Cmp(volume) < 0 {
			volume = *b.fillNext
		}
		b.fillNext = nil
	}
	if o.TIF == connector.FOK && volume.Cmp(o.Open()) < 0 {
		volume = connector.Decimal{}
	}
	worse := in.Tick
	if !buy {
		worse = worse.Neg()
	}
	if o.Kind == connector.Limit {
		worse = connector.Decimal{}
	}
	for rest := volume; rest.Sign() > 0; b.splitNext-- {
		part := rest
		if b.splitNext > 1 {
			part = in.Step
		}
		if part.Cmp(rest) > 0 {
			part = rest
		}
		b.fill(o, part, price)
		rest, price = add(rest, part.Neg()), add(price, worse)
	}
	b.splitNext = 0
	if o.Open().IsZero() {
		b.end(o, connector.StateFilled)
	} else if o.Kind != connector.Limit || o.ReduceOnly {
		b.end(o, connector.StateCancelled)
	}
}

func (b *Broker) fill(o *Order, volume, price connector.Decimal) {
	f := Fill{ID: b.next("X"), OrderID: o.ID, Reference: o.Reference, Symbol: o.Symbol, Side: o.Side, Volume: volume, Price: price,
		Fee: mul(mul(volume, price), connector.MustDecimal("0.0005")), Time: b.now()}
	p := b.positions[o.Symbol]
	switch {
	case p == nil:
		b.positions[o.Symbol] = &Position{Symbol: o.Symbol, Side: o.Side, Volume: volume, Price: price, SL: o.SL, TP: o.TP, Opened: f.Time}
	case p.Side == o.Side:
		total := add(p.Volume, volume)
		p.Price = div(add(mul(p.Volume, p.Price), mul(volume, price)), total)
		p.Volume = total
		if o.SL != nil {
			p.SL = o.SL
		}
		if o.TP != nil {
			p.TP = o.TP
		}
	default:
		f.Closed = volume
		if p.Volume.Cmp(volume) < 0 {
			f.Closed = p.Volume
		}
		gain := add(price, p.Price.Neg())
		if p.Side == connector.Sell {
			gain = gain.Neg()
		}
		f.Profit = mul(gain, f.Closed)
		switch rest := add(volume, p.Volume.Neg()); {
		case rest.Sign() < 0:
			p.Volume = rest.Neg()
		case rest.Sign() == 0:
			delete(b.positions, o.Symbol)
		default:
			b.positions[o.Symbol] = &Position{Symbol: o.Symbol, Side: o.Side, Volume: rest, Price: price, SL: o.SL, TP: o.TP, Opened: f.Time}
		}
	}
	b.balance = add(b.balance, add(f.Profit, f.Fee.Neg()))
	o.Fills = append(o.Fills, f)
	b.fills = append(b.fills, f)
}

// Cancel cancels an open order.
func (b *Broker) Cancel(id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	o := b.working(id)
	if o == nil {
		return NoSuchOrder
	}
	b.held = slices.DeleteFunc(b.held, func(h *heldOrder) bool { return h.o == o })
	b.end(o, connector.StateCancelled)
	return nil
}

// Change is a change of an open order or of a position's stops. A nil field
// stays; a zero SL or TP is removed.
type Change struct{ Price, SL, TP *connector.Decimal }

func (c Change) stops(sl, tp *connector.Decimal) (*connector.Decimal, *connector.Decimal) {
	one := func(old, to *connector.Decimal) *connector.Decimal {
		switch {
		case to == nil:
			return old
		case to.IsZero():
			return nil
		}
		return to
	}
	return one(sl, c.SL), one(tp, c.TP)
}

// Amend changes an open order.
func (b *Broker) Amend(id string, c Change) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	o := b.working(id)
	if o == nil {
		return NoSuchOrder
	}
	in, price := b.instrument(o.Symbol), *o.Price
	if c.Price != nil {
		price = *c.Price
	}
	sl, tp := c.stops(o.SL, o.TP)
	switch {
	case price.Sign() <= 0 || !multiple(price, in.Tick):
		return BadPrice
	case !stopsFit(o.Side, price, sl, tp) || !onTick(in, sl) || !onTick(in, tp):
		return BadStops
	case price.Equal(*o.Price) && same(sl, o.SL) && same(tp, o.TP):
		return NoChange
	}
	o.Price, o.SL, o.TP, o.Updated = &price, sl, tp, b.now()
	b.match(o, in)
	return nil
}

// SetStops changes the stops of a position.
func (b *Broker) SetStops(symbol string, c Change) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.positions[symbol]
	if p == nil {
		return NoSuchPos
	}
	in := b.instrument(symbol)
	price := in.Bid
	if p.Side == connector.Sell {
		price = in.Ask
	}
	sl, tp := c.stops(p.SL, p.TP)
	switch {
	case !stopsFit(p.Side, price, sl, tp) || !onTick(in, sl) || !onTick(in, tp):
		return BadStops
	case same(sl, p.SL) && same(tp, p.TP):
		return NoChange
	}
	p.SL, p.TP = sl, tp
	return nil
}

// The reads. Each one is a look at the account, which lets held orders go on.

// Orders returns the orders the broker still knows, oldest first.
func (b *Broker) Orders() []Order {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.look()
	var out []Order
	for _, o := range b.orders {
		gone := o.State != connector.StateWorking && len(o.Fills) == 0 && b.now().Sub(o.Updated) > b.opt.ForgetAfter
		if !gone && !b.isHeld(o) {
			out = append(out, o.copy())
		}
	}
	return out
}

// Fills returns every fill, oldest first.
func (b *Broker) Fills() []Fill {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.look()
	return slices.Clone(b.fills)
}

// Positions returns the open positions by symbol.
func (b *Broker) Positions() []Position {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.look()
	var out []Position
	for _, p := range b.positions {
		out = append(out, *p)
	}
	slices.SortFunc(out, func(x, y Position) int { return compare(x.Symbol, y.Symbol) })
	return out
}

// Movements returns the money that moved without a trade, oldest first.
func (b *Broker) Movements() []Movement {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.moves)
}

// Balance is the money in the account, and equity adds the open profit.
func (b *Broker) Balance() (balance, equity connector.Decimal) {
	b.mu.Lock()
	defer b.mu.Unlock()
	equity = b.balance
	for _, p := range b.positions {
		equity = add(equity, b.profit(p))
	}
	return b.balance, equity
}

// Profit is the open profit of a position at the current price.
func (b *Broker) Profit(symbol string) connector.Decimal {
	b.mu.Lock()
	defer b.mu.Unlock()
	if p := b.positions[symbol]; p != nil {
		return b.profit(p)
	}
	return connector.Decimal{}
}

// Bars returns the bars that open in the window, oldest first, the one that is
// not completed yet included. The prices move around the current bid.
func (b *Broker) Bars(symbol string, tf connector.Timeframe, start, end time.Time) []connector.Bar {
	b.mu.Lock()
	defer b.mu.Unlock()
	in, step := b.instrument(symbol), tf.Duration()
	if in == nil {
		return nil
	}
	var out []connector.Bar
	now := b.now()
	for t := start.UTC().Truncate(step); t.Before(end) && !t.After(now); t = t.Add(step) {
		if t.Before(start) {
			continue
		}
		up := mul(in.Tick, connector.DecimalFromInt(t.Unix()/int64(step.Seconds())%7+1))
		out = append(out, connector.Bar{Time: t, Open: in.Bid, High: add(in.Bid, up), Low: add(in.Bid, up.Neg()), Close: in.Bid, Volume: in.Min})
	}
	return out
}

// The methods below need b.mu.

func (b *Broker) profit(p *Position) connector.Decimal {
	in := b.instrument(p.Symbol)
	if p.Side == connector.Buy {
		return mul(add(in.Bid, p.Price.Neg()), p.Volume)
	}
	return mul(add(p.Price, in.Ask.Neg()), p.Volume)
}

func (b *Broker) look() {
	for _, h := range slices.Clone(b.held) {
		if h.reads--; h.reads < 0 {
			b.held = slices.DeleteFunc(b.held, func(x *heldOrder) bool { return x == h })
			b.process(h.o)
		}
	}
}

func (b *Broker) isHeld(o *Order) bool {
	return slices.ContainsFunc(b.held, func(h *heldOrder) bool { return h.o == o })
}

func (b *Broker) next(prefix string) string {
	b.last++
	return prefix + strconv.Itoa(100000+b.last)
}

func (b *Broker) newOrder(o Order) *Order {
	o.ID, o.State, o.Reason, o.Fills = b.next("O"), connector.StateWorking, "", nil
	o.Created = b.now()
	o.Updated = o.Created
	b.orders = append(b.orders, &o)
	return &o
}

func (b *Broker) end(o *Order, s connector.OrderState) { o.State, o.Updated = s, b.now() }

func (b *Broker) working(id string) *Order {
	for _, o := range b.orders {
		if o.ID == id && o.State == connector.StateWorking {
			return o
		}
	}
	return nil
}

func (b *Broker) instrument(symbol string) *Instrument {
	for i := range b.opt.Instruments {
		if b.opt.Instruments[i].Symbol == symbol {
			return &b.opt.Instruments[i]
		}
	}
	return nil
}

func (o *Order) copy() Order {
	c := *o
	c.Fills = slices.Clone(o.Fills)
	return c
}

func opposite(s connector.Side) connector.Side {
	if s == connector.Buy {
		return connector.Sell
	}
	return connector.Buy
}

// stopsFit: a buy's stop loss is below the price and its take profit above it.
func stopsFit(side connector.Side, price connector.Decimal, sl, tp *connector.Decimal) bool {
	if side == connector.Sell {
		sl, tp = tp, sl
	}
	return (sl == nil || sl.Sign() > 0 && sl.Cmp(price) < 0) && (tp == nil || tp.Cmp(price) > 0)
}

func onTick(in *Instrument, d *connector.Decimal) bool { return d == nil || multiple(*d, in.Tick) }

func same(a, b *connector.Decimal) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Equal(*b)
}

func compare(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func multiple(d, step connector.Decimal) bool {
	return new(big.Rat).Quo(d.Rat(), step.Rat()).IsInt()
}

func add(a, b connector.Decimal) connector.Decimal {
	return decimal(new(big.Rat).Add(a.Rat(), b.Rat()))
}

func mul(a, b connector.Decimal) connector.Decimal {
	return decimal(new(big.Rat).Mul(a.Rat(), b.Rat()))
}

func div(a, b connector.Decimal) connector.Decimal {
	return decimal(new(big.Rat).Quo(a.Rat(), b.Rat()))
}

func decimal(r *big.Rat) connector.Decimal {
	d, err := connector.DecimalFromRat(r, 10)
	if err != nil {
		panic(fmt.Sprintf("testkit: %v", err))
	}
	return d
}
