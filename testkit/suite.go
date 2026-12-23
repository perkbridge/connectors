package testkit

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

// Endpoint is a method and a path of the broker's API.
type Endpoint struct{ Method, Path string }

func (e Endpoint) String() string { return e.Method + " " + e.Path }

// Rig is a connector over a fresh fake broker, not signed in yet. The broker
// has at least 100 smallest volumes' worth of money.
type Rig struct {
	Connector connector.Connector
	Env       connector.Env
	Broker    *Broker
	Server    *Server
	Symbol    string
	// Volume is an even multiple of the smallest volume, so that half of it trades.
	Volume connector.Decimal
	// Place takes new orders and closes.
	Place Endpoint
	// TooMany is the broker's own "too many requests" answer.
	TooMany http.HandlerFunc
	// BadLogin is the login that the broker refuses.
	BadLogin connector.Credentials
	// Hosts and Allowed are everything the connector may ask for.
	Hosts   []string
	Allowed []Endpoint
	// Lacks names the cases that do not apply, with the reason.
	Lacks map[string]string

	mu    sync.Mutex
	texts []string
	refs  int
}

// Case is one rule. Run returns what is wrong.
type Case struct {
	Name, Rule string
	Run        func(ctx context.Context, r *Rig) error
}

// Run runs every case against a rig of its own.
func Run(t *testing.T, build func(testing.TB) *Rig) {
	for _, c := range Cases() {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			r := build(t)
			if why := r.Lacks[c.Name]; why != "" {
				t.Skipf("does not apply: %s", why)
			}
			if err := r.Check(t.Context(), c); err != nil {
				t.Errorf("%s\n%v", c.Rule, err)
			}
		})
	}
}

// Check runs one case and the rules that hold in all of them: only the
// allowed addresses are used, and no text holds a secret.
func (r *Rig) Check(ctx context.Context, c Case) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	err := c.Run(ctx, r)
	if e := r.Connector.Disconnect(ctx); e != nil {
		err = errors.Join(err, fmt.Errorf("Disconnect: %w", e))
	}
	for _, q := range r.Server.Requests() {
		if !slices.Contains(r.Hosts, q.Host) || !slices.Contains(r.Allowed, Endpoint{q.Method, q.Path}) {
			err = errors.Join(err, fmt.Errorf("a request that is not allowed: %s %s%s", q.Method, q.Host, q.Path))
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, text := range append(r.texts, fmt.Sprint(err)) {
		for _, name := range r.Env.Credentials.Names() {
			if s := r.Env.Credentials.Reveal(name); len(s) >= 6 && strings.Contains(text, s) {
				return errors.Join(errors.New("a text holds a value of the login"), err)
			}
		}
	}
	return err
}

func (r *Rig) say(text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.texts = append(r.texts, text)
}

func (r *Rig) heard(err error) error {
	if err != nil {
		r.say(err.Error())
	}
	return err
}

// ref is a reference as the platform makes them.
func (r *Rig) ref() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refs++
	return fmt.Sprintf("nile-zz9z%09d", r.refs)
}

func (r *Rig) connect(ctx context.Context) error {
	s, err := r.Connector.Connect(ctx, r.Env)
	if r.heard(err) != nil {
		return fmt.Errorf("Connect: %w", err)
	}
	r.say(s.Detail)
	if s.State != connector.Connected || s.CloseOnly != "" {
		return fmt.Errorf("Connect: %+v, want connected", s)
	}
	return nil
}

// market is a market order over the rig's volume.
func (r *Rig) market(side connector.Side) connector.OrderRequest {
	return connector.OrderRequest{Reference: r.ref(), Symbol: r.Symbol, Side: side, Kind: connector.Market, Volume: r.Volume, TIF: connector.IOC}
}

// prices returns the price and a distance of about a tenth of it, on the tick.
func (r *Rig) prices() (bid, ask, tenth connector.Decimal) {
	for _, in := range r.Broker.Instruments() {
		if in.Symbol == r.Symbol {
			steps := new(big.Rat).Quo(in.Bid.Rat(), new(big.Rat).Mul(in.Tick.Rat(), big.NewRat(10, 1)))
			whole := new(big.Int).Quo(steps.Num(), steps.Denom())
			return in.Bid, in.Ask, decimal(new(big.Rat).Mul(new(big.Rat).SetInt(whole), in.Tick.Rat()))
		}
	}
	panic("testkit: the rig's symbol is not an instrument")
}

// resting is a buy limit a tenth below the price.
func (r *Rig) resting() connector.OrderRequest {
	bid, _, tenth := r.prices()
	price := add(bid, tenth.Neg())
	return connector.OrderRequest{Reference: r.ref(), Symbol: r.Symbol, Side: connector.Buy, Kind: connector.Limit, Volume: r.Volume, Price: &price, TIF: connector.GTC}
}

// writeDeadline is what the cases give an order call; the platform's is longer.
const writeDeadline = 3 * time.Second

// call runs an order call and checks that it comes back in time.
func (r *Rig) call(ctx context.Context, limit time.Duration, f func(context.Context) connector.Outcome) (connector.Outcome, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	done := make(chan connector.Outcome, 1)
	go func() { done <- f(ctx) }()
	select {
	case o := <-done:
		r.say(o.Text())
		return o, nil
	case <-time.After(limit + time.Second):
		return connector.Outcome{}, errors.New("an order call did not come back after its deadline")
	}
}

func (r *Rig) place(ctx context.Context, q connector.OrderRequest) (connector.Outcome, error) {
	return r.call(ctx, writeDeadline, func(ctx context.Context) connector.Outcome { return r.Connector.Place(ctx, q) })
}

func (r *Rig) closing(p connector.Position, volume connector.Decimal) connector.CloseRequest {
	return connector.CloseRequest{Reference: r.ref(), Symbol: p.Symbol, Side: p.Side, Volume: volume}
}

func (r *Rig) close(ctx context.Context, q connector.CloseRequest) (connector.Outcome, error) {
	return r.call(ctx, writeDeadline, func(ctx context.Context) connector.Outcome { return r.Connector.Close(ctx, q) })
}

func (r *Rig) find(ctx context.Context, ref string, since time.Time) (connector.Found, error) {
	f, err := r.Connector.Find(ctx, ref, since)
	return f, r.heard(err)
}

// settled searches until the order is there in one of the states.
func (r *Rig) settled(ctx context.Context, ref string, states ...connector.OrderState) (connector.FoundOrder, error) {
	since := time.Now().Add(-time.Hour)
	var last string
	for range 20 {
		f, err := r.find(ctx, ref, since)
		switch {
		case err != nil:
			last = err.Error()
		case f.CoveredFrom.After(since):
			return connector.FoundOrder{}, fmt.Errorf("Find reached back to %s only", f.CoveredFrom)
		case len(f.Orders) > 1:
			return connector.FoundOrder{}, fmt.Errorf("Find returned %d orders for one reference", len(f.Orders))
		case len(f.Orders) == 1:
			o := f.Orders[0]
			if o.Reference != ref {
				return o, fmt.Errorf("Find returned the reference %q for %q", o.Reference, ref)
			}
			if slices.Contains(states, o.State) {
				return o, r.sameFills(o)
			}
			last = "state " + string(o.State)
		default:
			last = "not found"
		}
		time.Sleep(20 * time.Millisecond)
	}
	return connector.FoundOrder{}, fmt.Errorf("Find of %s never said %v: %s", ref, states, last)
}

// sameFills compares what Find says with what the broker did.
func (r *Rig) sameFills(o connector.FoundOrder) error {
	var want []Fill
	for _, f := range r.Broker.Fills() {
		if f.Reference == o.Reference {
			want = append(want, f)
		}
	}
	if err := sameExecutions(o.Executions, want); err != nil {
		return fmt.Errorf("Find of %s: %w", o.Reference, err)
	}
	if len(want) > 0 && !slices.Equal(o.PositionIDs, []string{r.Symbol}) {
		return fmt.Errorf("Find of %s: position ids %v, want the symbol", o.Reference, o.PositionIDs)
	}
	return nil
}

func sameExecutions(got []connector.Execution, want []Fill) error {
	if len(got) != len(want) {
		return fmt.Errorf("%d executions, the broker has %d", len(got), len(want))
	}
	for i, x := range got {
		if w := want[i]; x.ID != w.ID || !x.Volume.Equal(w.Volume) || !x.Price.Equal(w.Price) || x.Time.Sub(w.Time).Abs() > time.Second {
			return fmt.Errorf("execution %+v, the broker has %+v", x, w)
		}
	}
	return nil
}

// orderIs checks an outcome: Filled and PartiallyFilled need the broker's own fills.
func (r *Rig) orderIs(o connector.Outcome, ref string, allowed ...string) error {
	if !slices.Contains(allowed, o.Status()) {
		return fmt.Errorf("the outcome is %s (%s), want %s", o.Status(), o.Text(), strings.Join(allowed, " or "))
	}
	var volume connector.Decimal
	for _, f := range r.Broker.Fills() {
		if f.Reference == ref {
			volume = add(volume, f.Volume)
		}
	}
	full := false
	for _, x := range r.Broker.Orders() {
		full = full || x.Reference == ref && x.Volume.Equal(volume)
	}
	switch {
	case o.Status() == "filled" && !full:
		return fmt.Errorf("the outcome is filled, the broker filled %s", volume)
	case o.Status() == "partially_filled" && (full || volume.IsZero()):
		return fmt.Errorf("the outcome is partially filled, the broker filled %s", volume)
	}
	return nil
}

func (r *Rig) ordersOf(ref string) (n int) {
	for _, o := range r.Broker.Orders() {
		if o.Reference == ref {
			n++
		}
	}
	return n
}

// position reads the one position through the connector and compares it.
func (r *Rig) position(ctx context.Context) (connector.Position, error) {
	ps, err := r.Connector.Positions(ctx)
	if r.heard(err) != nil {
		return connector.Position{}, fmt.Errorf("Positions: %w", err)
	}
	real := r.Broker.Positions()
	if len(ps) != len(real) || len(ps) != 1 {
		return connector.Position{}, fmt.Errorf("Positions: %d positions, the broker has %d, want 1", len(ps), len(real))
	}
	p, w := ps[0], real[0]
	if p.ID != w.Symbol || p.Symbol != w.Symbol || p.Side != w.Side || !p.Volume.Equal(w.Volume) || !p.Price.Equal(w.Price) || !same(p.SL, w.SL) || !same(p.TP, w.TP) {
		return p, fmt.Errorf("Positions: %+v, the broker has %+v", p, w)
	}
	if p.OpenedAt.IsZero() {
		return p, errors.New("Positions: no opening time")
	}
	return p, nil
}

func (r *Rig) flat(ctx context.Context) error {
	ps, err := r.Connector.Positions(ctx)
	if r.heard(err) != nil {
		return fmt.Errorf("Positions: %w", err)
	}
	if real := r.Broker.Positions(); len(ps) != 0 || len(real) != 0 {
		return fmt.Errorf("%d positions, the broker has %d, want none", len(ps), len(real))
	}
	return nil
}

// open opens a position and returns it.
func (r *Rig) open(ctx context.Context, q connector.OrderRequest) (connector.Position, error) {
	o, err := r.place(ctx, q)
	if err == nil {
		err = r.orderIs(o, q.Reference, "filled", "uncertain")
	}
	if err == nil {
		_, err = r.settled(ctx, q.Reference, connector.StateFilled)
	}
	if err != nil {
		return connector.Position{}, err
	}
	return r.position(ctx)
}

// rest places a pending order and returns it from the book.
func (r *Rig) rest(ctx context.Context, q connector.OrderRequest) (connector.PendingOrder, error) {
	o, err := r.place(ctx, q)
	if err == nil {
		err = r.orderIs(o, q.Reference, "uncertain")
	}
	if err == nil {
		_, err = r.settled(ctx, q.Reference, connector.StateWorking)
	}
	if err != nil {
		return connector.PendingOrder{}, err
	}
	return r.pending(ctx, q)
}

// pending finds q in the book, with every field.
func (r *Rig) pending(ctx context.Context, q connector.OrderRequest) (connector.PendingOrder, error) {
	b, err := r.Connector.Orders(ctx)
	if r.heard(err) != nil {
		return connector.PendingOrder{}, fmt.Errorf("Orders: %w", err)
	}
	if !b.Complete {
		return connector.PendingOrder{}, errors.New("Orders: not complete although nothing failed")
	}
	for _, o := range b.Orders {
		if o.Reference != q.Reference {
			continue
		}
		if o.ID == "" || o.Symbol != q.Symbol || o.Side != q.Side || o.Kind != q.Kind || !o.Volume.Equal(q.Volume) || !o.Price.Equal(*q.Price) || !same(o.SL, q.SL) || !same(o.TP, q.TP) || o.CreatedAt.IsZero() {
			return o, fmt.Errorf("Orders: %+v, asked for %+v", o, q)
		}
		return o, nil
	}
	return connector.PendingOrder{}, fmt.Errorf("Orders: %s is not there", q.Reference)
}

func optional[T any](c connector.Connector, name string) (T, error) {
	x, ok := c.(T)
	if !ok {
		return x, fmt.Errorf("the connector has no %s; put the case into Rig.Lacks when the manifest does not list it", name)
	}
	return x, nil
}
