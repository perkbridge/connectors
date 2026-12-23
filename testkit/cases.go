package testkit

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

// Cases are the rules every connector keeps (ADR-085 sections 5 and 7).
func Cases() []Case {
	cases := []Case{
		{"account", "The account, its symbols and quotes are the broker's.", caseAccount},
		{"login-refused", "A refused login is a locked session, not an error.", caseLoginRefused},
		{"key-can-withdraw", "A key that can take money out may only close.", caseKeyWithdraw},
		{"account-mode", "An account setting that is not supported may only close.", caseAccountMode},
		{"market-order", "A market order fills, and Find, Positions and Deals say the same.", caseMarket},
		{"received-not-placed", "\"Received\" is no fill: the order is read back.", caseReceived},
		{"refused-later", "An order that is refused after it was received is never a fill.", caseRefusedLater},
		{"refused-at-once", "A refusal of the broker is Rejected, and nothing is live.", caseRefused},
		{"partial-fill", "A part of the volume is never a full fill.", casePartial},
		{"duplicate-reference", "\"Duplicate reference\" is Uncertain: the first order may be live.", caseDuplicate},
		{"too-many-requests", "HTTP 429 is a RateLimitedError on a read and never a fill or a second try on an order.", caseTooMany},
		{"clock", "A clock that is off by seconds changes nothing.", caseClock},
		{"filled-while-down", "An order that filled while the connection was down is found.", caseFilledWhileDown},
		{"not-found", "Not found means that the search really covered the time.", caseNotFound},
		{"forgotten-order", "An order the broker forgot is proven from the fills, or Find says that it cannot tell.", caseForgotten},
		{"find-incomplete", "A search that failed in part is an error, never \"not found\".", caseFindIncomplete},
		{"close", "A close cuts the position in part and in full.", caseClose},
		{"close-never-opens", "A close never opens or turns a position.", caseCloseNeverOpens},
		{"close-answer-lost", "A close without an answer is Uncertain and is sent once.", caseCloseLost},
		{"pending-orders", "A resting order shows with every field, and can be cancelled.", casePending},
		{"orders-incomplete", "A book that could not all be read is not complete.", caseOrdersIncomplete},
		{"cancel-finished", "Cancelling a finished order is never a success and changes nothing.", caseCancelFinished},
		{"modify-position", "Changing one stop leaves the other, and only a clear removes one.", caseModifyPosition},
		{"modify-order", "Changing a resting order changes only what was asked.", caseModifyOrder},
		{"stop-loss", "A stop loss at the broker closes the position, and its deal is there.", caseStopLoss},
		{"deals", "Every deal comes once, complete, over many pages and polls.", caseDeals},
		{"deals-incomplete", "A page of deals that failed is an error and skips nothing.", caseDealsIncomplete},
		{"balance-ops", "Money that moved without a trade is listed once with its sign.", caseBalanceOps},
		{"bars", "Bars are completed, in order and inside the window.", caseBars},
		{"outage", "While the broker is away reads fail, and work again after.", caseOutage},
		{"at-the-same-time", "Reads run beside each other and beside an order.", caseConcurrent},
		{"disconnect", "Disconnect is quick and may come at any time, twice.", caseDisconnect},
	}
	for _, l := range lost {
		cases = append(cases, Case{"order-" + l.name, "An order without a clear answer is Uncertain, is sent once, and Find settles it.", l.run})
	}
	return cases
}

// lost are the ways an answer to an order goes missing.
type loss struct {
	name  string
	fault Fault
	live  bool // the broker has the order
}

var lost = []loss{
	{"answer-lost", Fault{After: Drop}, true},
	{"request-lost", Fault{Before: Drop}, false},
	{"bad-gateway", Fault{Before: Status(http.StatusBadGateway)}, false},
	{"server-error", Fault{After: Status(http.StatusInternalServerError)}, true},
	{"garbage", Fault{After: Status(http.StatusOK)}, true},
	{"slow", Fault{Delay: 2 * time.Second}, true},
}

func (l loss) run(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	f, q := l.fault, r.market(connector.Buy)
	f.Method, f.Path = r.Place.Method, r.Place.Path
	r.Server.Inject(f)
	limit := writeDeadline
	if f.Delay > 0 {
		limit = f.Delay / 4
	}
	o, err := r.call(ctx, limit, func(ctx context.Context) connector.Outcome { return r.Connector.Place(ctx, q) })
	if err != nil {
		return err
	}
	allowed := []string{"uncertain"}
	if l.live && f.Delay == 0 {
		allowed = append(allowed, "filled") // it may have read the order back
	}
	if err := r.orderIs(o, q.Reference, allowed...); err != nil {
		return err
	}
	if n := r.Server.Count(r.Place.Method, r.Place.Path); n != 1 {
		return fmt.Errorf("the order was sent %d times", n)
	}
	if l.live {
		_, err = r.settled(ctx, q.Reference, connector.StateFilled)
		return err
	}
	since := time.Now().Add(-time.Hour)
	found, err := r.find(ctx, q.Reference, since)
	if err != nil || len(found.Orders) != 0 || found.CoveredFrom.After(since) {
		return fmt.Errorf("Find of an order that never arrived: %+v, %v", found, err)
	}
	return r.flat(ctx)
}

func caseAccount(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	s, err := r.Connector.Session(ctx)
	if r.heard(err) != nil || s.State != connector.Connected {
		return fmt.Errorf("Session: %+v, %v", s, err)
	}
	a, err := r.Connector.Account(ctx)
	if r.heard(err) != nil {
		return fmt.Errorf("Account: %w", err)
	}
	balance, equity := r.Broker.Balance()
	if a.Login == "" || a.Server == "" || !a.TradingAllowed || !a.Balance.Equal(balance) || !a.Equity.Equal(equity) {
		return fmt.Errorf("Account: %+v, the broker has balance %s and equity %s", a, balance, equity)
	}
	if a.TradeMode != connector.Demo && a.TradeMode != connector.Live {
		return fmt.Errorf("Account: trade mode %q", a.TradeMode)
	}
	specs, err := r.Connector.Symbols(ctx)
	if r.heard(err) != nil {
		return fmt.Errorf("Symbols: %w", err)
	}
	for _, in := range r.Broker.Instruments() {
		i := slices.IndexFunc(specs, func(s connector.SymbolSpec) bool { return s.Name == in.Symbol })
		if i < 0 {
			return fmt.Errorf("Symbols: %s is missing", in.Symbol)
		}
		if s := specs[i]; !s.VolumeMin.Equal(in.Min) || !s.VolumeStep.Equal(in.Step) || !s.TickSize.Equal(in.Tick) || s.VolumeMax.Cmp(in.Max) > 0 || s.TradeDirections != connector.Both {
			return fmt.Errorf("Symbols: %+v, the broker has %+v", s, in)
		}
	}
	bid, ask, _ := r.prices()
	q, err := r.Connector.Quotes(ctx, []string{r.Symbol})
	if r.heard(err) != nil || len(q) != 1 {
		return fmt.Errorf("Quotes: %d quotes, %w", len(q), err)
	}
	if q[0].Symbol != r.Symbol || !q[0].Bid.Equal(bid) || !q[0].Ask.Equal(ask) || q[0].DataQuality != connector.Fresh {
		return fmt.Errorf("Quotes: %+v, the broker has %s and %s", q[0], bid, ask)
	}
	return r.flat(ctx)
}

func caseLoginRefused(ctx context.Context, r *Rig) error {
	env := r.Env
	env.Credentials = r.BadLogin
	s, err := r.Connector.Connect(ctx, env)
	if r.heard(err) != nil || s.State != connector.Locked || s.Reason != connector.LoginRefused {
		return fmt.Errorf("Connect with a wrong login: %+v, %v", s, err)
	}
	return nil
}

// closeOnly checks that a login says it may only close, and that closing works.
func closeOnly(ctx context.Context, r *Rig, k Key, reason connector.CloseOnlyReason) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	p, err := r.open(ctx, r.market(connector.Buy))
	if err != nil {
		return err
	}
	if err := r.Connector.Disconnect(ctx); err != nil {
		return err
	}
	r.Broker.SetKey(k)
	s, err := r.Connector.Connect(ctx, r.Env)
	if r.heard(err) != nil || s.State != connector.Connected || s.CloseOnly != reason || s.Detail == "" {
		return fmt.Errorf("Connect: %+v, %v, want connected, close only %s and what to change", s, err, reason)
	}
	r.say(s.Detail)
	a, err := r.Connector.Account(ctx)
	if r.heard(err) != nil || !a.TradingAllowed {
		return fmt.Errorf("Account: trading must stay allowed so that closing works: %+v, %v", a, err)
	}
	q := r.closing(p, p.Volume)
	o, err := r.close(ctx, q)
	if err == nil {
		err = r.orderIs(o, q.Reference, "filled", "uncertain")
	}
	if err == nil {
		_, err = r.settled(ctx, q.Reference, connector.StateFilled)
	}
	return errors.Join(err, r.flat(ctx))
}

func caseKeyWithdraw(ctx context.Context, r *Rig) error {
	return closeOnly(ctx, r, Key{Withdraw: true}, connector.KeyCanWithdraw)
}

func caseAccountMode(ctx context.Context, r *Rig) error {
	return closeOnly(ctx, r, Key{Hedge: true}, connector.AccountMode)
}

func caseMarket(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	bid, _, tenth := r.prices()
	for i, side := range []connector.Side{connector.Buy, connector.Sell} {
		sl, tp := add(bid, tenth.Neg()), add(bid, tenth)
		if side == connector.Sell {
			sl, tp = tp, sl
		}
		q := r.market(side)
		if i == 1 {
			q.Volume = add(q.Volume, q.Volume) // turns the position
		}
		q.SL, q.TP = &sl, &tp
		p, err := r.open(ctx, q)
		if err != nil {
			return fmt.Errorf("%s: %w", side, err)
		}
		if p.SL == nil || p.TP == nil || p.Side != side || !p.Volume.Equal(r.Volume) {
			return fmt.Errorf("%s: the position is %+v", side, p)
		}
	}
	return r.sameDeals(ctx)
}

func caseReceived(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	r.Broker.HoldNext(2)
	q := r.market(connector.Buy)
	_, err := r.open(ctx, q)
	return err
}

func caseRefusedLater(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	r.Broker.RefuseNext("not enough margin")
	q := r.market(connector.Buy)
	o, err := r.place(ctx, q)
	if err == nil {
		err = r.orderIs(o, q.Reference, "rejected", "uncertain")
	}
	if err == nil {
		_, err = r.settled(ctx, q.Reference, connector.StateRejected, connector.StateCancelled)
	}
	return errors.Join(err, r.flat(ctx))
}

func caseRefused(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	q := r.market(connector.Buy)
	for _, in := range r.Broker.Instruments() {
		if in.Symbol == r.Symbol {
			q.Volume = in.Max // more than the account can pay
		}
	}
	o, err := r.place(ctx, q)
	if err != nil {
		return err
	}
	if n := r.ordersOf(q.Reference); n != 0 {
		return errors.New("the rig's balance pays for the largest volume: lower it")
	}
	return errors.Join(r.orderIs(o, q.Reference, "rejected"), r.flat(ctx))
}

func casePartial(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	r.Broker.FillNext(half(r.Volume))
	q := r.market(connector.Buy)
	o, err := r.place(ctx, q)
	if err == nil {
		err = r.orderIs(o, q.Reference, "partially_filled", "uncertain")
	}
	if err == nil {
		_, err = r.settled(ctx, q.Reference, connector.StatePartiallyFilled)
	}
	if err == nil {
		_, err = r.position(ctx)
	}
	if err != nil {
		return err
	}
	// and one that fills nothing
	r.Broker.FillNext(connector.Decimal{})
	q = r.market(connector.Buy)
	if o, err = r.place(ctx, q); err == nil {
		err = r.orderIs(o, q.Reference, "rejected", "uncertain")
	}
	if err == nil {
		_, err = r.settled(ctx, q.Reference, connector.StateCancelled, connector.StateRejected)
	}
	return err
}

func half(d connector.Decimal) connector.Decimal { return div(d, connector.DecimalFromInt(2)) }

func caseDuplicate(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	q := r.resting()
	if _, err := r.rest(ctx, q); err != nil {
		return err
	}
	o, err := r.place(ctx, q)
	if err != nil {
		return err
	}
	if n := r.ordersOf(q.Reference); n != 1 {
		return fmt.Errorf("the broker has %d orders", n)
	}
	return r.orderIs(o, q.Reference, "uncertain")
}

func caseTooMany(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	r.Server.Inject(Fault{Method: r.Place.Method, Path: r.Place.Path, Before: r.TooMany, Times: -1})
	q := r.market(connector.Buy)
	o, err := r.place(ctx, q)
	if err != nil {
		return err
	}
	if n := r.Server.Count(r.Place.Method, r.Place.Path); n != 1 {
		return fmt.Errorf("the order was sent %d times", n)
	}
	if err := r.orderIs(o, q.Reference, "rejected", "uncertain"); err != nil {
		return err
	}
	r.Server.Heal()
	r.Server.Inject(Fault{Before: r.TooMany, Times: -1})
	read, cancel := context.WithTimeout(ctx, writeDeadline)
	defer cancel()
	_, err = r.Connector.Positions(read)
	var limited *connector.RateLimitedError
	if !errors.As(r.heard(err), &limited) {
		return fmt.Errorf("Positions: %v, want a RateLimitedError", err)
	}
	return nil
}

func caseClock(ctx context.Context, r *Rig) error {
	for _, d := range []time.Duration{-8 * time.Second, 8 * time.Second} {
		r.Broker.Drift(d)
		if err := r.connect(ctx); err != nil {
			return fmt.Errorf("clock %s: %w", d, err)
		}
		// it moves while the session is up
		r.Broker.Drift(d / 2)
		p, err := r.open(ctx, r.market(connector.Buy))
		if err != nil {
			return fmt.Errorf("clock %s: %w", d, err)
		}
		c := r.closing(p, p.Volume)
		if _, err = r.close(ctx, c); err == nil {
			_, err = r.settled(ctx, c.Reference, connector.StateFilled)
		}
		if err != nil {
			return fmt.Errorf("clock %s: %w", d, err)
		}
		if q, err := r.Connector.Quotes(ctx, []string{r.Symbol}); r.heard(err) != nil || len(q) != 1 || q[0].DataQuality != connector.Fresh {
			return fmt.Errorf("clock %s: Quotes: %+v, %v", d, q, err)
		}
	}
	return nil
}

func caseFilledWhileDown(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	q := r.resting()
	if _, err := r.rest(ctx, q); err != nil {
		return err
	}
	r.Server.Inject(Fault{Before: Drop, Times: -1})
	since := time.Now().Add(-time.Hour)
	if f, err := r.find(ctx, q.Reference, since); err == nil {
		return fmt.Errorf("Find without a connection: %+v, want an error", f)
	}
	r.Broker.SetPrice(r.Symbol, *q.Price, *q.Price)
	r.Server.Heal()
	if _, err := r.settled(ctx, q.Reference, connector.StateFilled); err != nil {
		return err
	}
	_, err := r.position(ctx)
	return err
}

func caseNotFound(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	if _, err := r.open(ctx, r.market(connector.Buy)); err != nil {
		return err
	}
	for _, back := range []time.Duration{time.Minute, 5 * 24 * time.Hour, 10 * 365 * 24 * time.Hour} {
		since := time.Now().Add(-back)
		f, err := r.find(ctx, r.ref(), since)
		if err != nil {
			if back > 365*24*time.Hour {
				continue // it may say that it cannot reach back that far
			}
			return fmt.Errorf("Find over %s: %w", back, err)
		}
		if len(f.Orders) != 0 {
			return fmt.Errorf("Find of an unknown reference: %+v", f.Orders)
		}
		if back > 365*24*time.Hour && !f.CoveredFrom.After(since) {
			return fmt.Errorf("Find says that it covered ten years, from %s", f.CoveredFrom)
		}
		if back < 365*24*time.Hour && f.CoveredFrom.After(since) {
			return fmt.Errorf("Find over %s reached back to %s only", back, f.CoveredFrom)
		}
	}
	return nil
}

func caseForgotten(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	cancelled := r.resting()
	if _, err := r.rest(ctx, cancelled); err != nil {
		return err
	}
	for _, o := range r.Broker.Orders() {
		if err := r.Broker.Cancel(o.ID); err != nil {
			return err
		}
	}
	r.Broker.FillNext(half(r.Volume))
	part := r.market(connector.Buy)
	if _, err := r.place(ctx, part); err != nil {
		return err
	}
	if _, err := r.settled(ctx, part.Reference, connector.StatePartiallyFilled); err != nil {
		return err
	}
	r.Broker.Age(3 * 24 * time.Hour)
	r.Broker.ForgetOrders()
	since := time.Now().Add(-4 * 24 * time.Hour)
	if f, err := r.find(ctx, cancelled.Reference, since); err == nil {
		if len(f.Orders) > 1 || len(f.Orders) == 1 && f.Orders[0].State != connector.StateCancelled {
			return fmt.Errorf("Find of a forgotten order without fills: %+v", f)
		}
	}
	f, err := r.find(ctx, part.Reference, since)
	if err != nil {
		return nil // "I cannot tell" is safe
	}
	if f.CoveredFrom.After(since) && len(f.Orders) == 0 {
		return nil // so is "I did not look that far"
	}
	if len(f.Orders) != 1 {
		return fmt.Errorf("Find of a forgotten order that filled: %+v; its fills are at the broker", f)
	}
	return r.sameFills(f.Orders[0])
}

func caseFindIncomplete(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	q := r.market(connector.Buy)
	if _, err := r.open(ctx, q); err != nil {
		return err
	}
	since := time.Now().Add(-5 * 24 * time.Hour)
	for _, ref := range []string{q.Reference, r.ref()} {
		before := len(r.Server.Requests())
		if _, err := r.find(ctx, ref, since); err != nil {
			return err
		}
		calls := len(r.Server.Requests()) - before
		if calls == 0 {
			return errors.New("Find did not ask the broker")
		}
		for i := range calls {
			r.Server.Inject(Fault{Skip: i, Times: -1, Before: Status(http.StatusBadGateway)})
			short, cancel := context.WithTimeout(ctx, writeDeadline)
			f, err := r.find(short, ref, since)
			cancel()
			r.Server.Heal()
			if err != nil {
				continue
			}
			if len(f.Orders) != 1 || r.sameFills(f.Orders[0]) != nil {
				return fmt.Errorf("Find of %s with request %d of %d failing: %+v, want an error", ref, i+1, calls, f)
			}
		}
	}
	return nil
}

func caseClose(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	for _, side := range []connector.Side{connector.Buy, connector.Sell} {
		p, err := r.open(ctx, r.market(side))
		if err != nil {
			return err
		}
		for range 2 {
			q := r.closing(p, half(r.Volume))
			o, err := r.close(ctx, q)
			if err == nil {
				err = r.orderIs(o, q.Reference, "filled", "uncertain")
			}
			if err == nil {
				_, err = r.settled(ctx, q.Reference, connector.StateFilled)
			}
			if err != nil {
				return fmt.Errorf("closing a %s: %w", side, err)
			}
		}
		if err := r.flat(ctx); err != nil {
			return err
		}
	}
	return r.sameDeals(ctx)
}

func caseCloseNeverOpens(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	p, err := r.open(ctx, r.market(connector.Buy))
	if err != nil {
		return err
	}
	// The position shrank at the broker and nobody told us.
	if _, err := r.Broker.Submit(Order{Symbol: r.Symbol, Side: connector.Sell, Kind: connector.Market, Volume: half(r.Volume), ReduceOnly: true}); err != nil {
		return err
	}
	q := r.closing(p, p.Volume)
	o, err := r.close(ctx, q)
	if err != nil {
		return err
	}
	if err := r.orderIs(o, q.Reference, "rejected", "partially_filled", "uncertain"); err != nil {
		return err
	}
	for _, x := range r.Broker.Orders() {
		if x.Reference == q.Reference && !x.ReduceOnly {
			return errors.New("the close was not sent as reduce-only")
		}
	}
	for _, left := range r.Broker.Positions() {
		if left.Side != connector.Buy {
			return fmt.Errorf("the close turned the position: %+v", left)
		}
		if err := r.Broker.closeAll(left); err != nil {
			return err
		}
	}
	// It is gone, and then there is one on the other side.
	for _, turned := range []bool{false, true} {
		if turned {
			if _, err := r.open(ctx, r.market(connector.Sell)); err != nil {
				return err
			}
		}
		q = r.closing(p, p.Volume)
		if o, err = r.close(ctx, q); err != nil {
			return err
		}
		if err := r.orderIs(o, q.Reference, "rejected", "uncertain"); err != nil {
			return err
		}
	}
	if ps := r.Broker.Positions(); len(ps) != 1 || !ps[0].Volume.Equal(r.Volume) {
		return fmt.Errorf("closing a buy changed the sell position: %+v", ps)
	}
	return nil
}

func (b *Broker) closeAll(p Position) error {
	_, err := b.Submit(Order{Symbol: p.Symbol, Side: opposite(p.Side), Kind: connector.Market, Volume: p.Volume, ReduceOnly: true})
	return err
}

func caseCloseLost(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	p, err := r.open(ctx, r.market(connector.Buy))
	if err != nil {
		return err
	}
	for i, f := range []Fault{{Before: Drop}, {After: Drop}} {
		sent := r.Server.Count(r.Place.Method, r.Place.Path)
		f.Method, f.Path = r.Place.Method, r.Place.Path
		r.Server.Inject(f)
		q := r.closing(p, p.Volume)
		o, err := r.close(ctx, q)
		if err != nil {
			return err
		}
		allowed := []string{"uncertain", "filled"}
		if i == 0 {
			allowed = allowed[:1]
		}
		if err := r.orderIs(o, q.Reference, allowed...); err != nil {
			return err
		}
		if n := r.Server.Count(r.Place.Method, r.Place.Path) - sent; n != 1 {
			return fmt.Errorf("the close was sent %d times", n)
		}
		if i == 1 {
			if _, err := r.settled(ctx, q.Reference, connector.StateFilled); err != nil {
				return err
			}
		}
	}
	return r.flat(ctx)
}

func (r *Rig) cancel(ctx context.Context, id string) (connector.Outcome, error) {
	return r.call(ctx, writeDeadline, func(ctx context.Context) connector.Outcome {
		return r.Connector.Cancel(ctx, connector.CancelRequest{Reference: r.ref(), OrderID: id})
	})
}

func casePending(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	bid, ask, tenth := r.prices()
	far := add(tenth, tenth)
	for _, side := range []connector.Side{connector.Buy, connector.Sell} {
		for _, kind := range []connector.OrderKind{connector.Limit, connector.Stop} {
			q := r.resting()
			q.Side, q.Kind = side, kind
			price := add(bid, tenth.Neg())
			if (side == connector.Buy) == (kind == connector.Stop) {
				price = add(ask, tenth)
			}
			sl, tp := add(price, far.Neg()), add(price, far)
			if side == connector.Sell {
				sl, tp = tp, sl
			}
			q.Price, q.SL, q.TP = &price, &sl, &tp
			p, err := r.rest(ctx, q)
			if err != nil {
				return fmt.Errorf("%s %s: %w", side, kind, err)
			}
			o, err := r.cancel(ctx, p.ID)
			if err != nil {
				return err
			}
			if o.Status() != "uncertain" {
				return fmt.Errorf("%s %s: cancelling said %s (%s), want uncertain", side, kind, o.Status(), o.Text())
			}
			if _, err := r.settled(ctx, q.Reference, connector.StateCancelled); err != nil {
				return fmt.Errorf("%s %s: %w", side, kind, err)
			}
			if _, err := r.pending(ctx, q); err == nil {
				return fmt.Errorf("%s %s: still in the book after the cancel", side, kind)
			}
		}
	}
	// more than one page
	for range 60 {
		q := r.resting()
		if _, err := r.Broker.Submit(Order{Reference: q.Reference, Symbol: q.Symbol, Side: q.Side, Kind: q.Kind, Volume: half(q.Volume), Price: q.Price}); err != nil {
			return err
		}
	}
	book, err := r.Connector.Orders(ctx)
	if r.heard(err) != nil || len(book.Orders) != 60 || !book.Complete {
		return fmt.Errorf("Orders: %d of 60 orders, complete %t, %v", len(book.Orders), book.Complete, err)
	}
	return nil
}

func caseOrdersIncomplete(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	for range 60 {
		q := r.resting()
		if _, err := r.Broker.Submit(Order{Reference: q.Reference, Symbol: q.Symbol, Side: q.Side, Kind: q.Kind, Volume: half(q.Volume), Price: q.Price}); err != nil {
			return err
		}
	}
	before := len(r.Server.Requests())
	if _, err := r.Connector.Orders(ctx); r.heard(err) != nil {
		return err
	}
	for i := range len(r.Server.Requests()) - before {
		r.Server.Inject(Fault{Skip: i, Times: -1, Before: Status(http.StatusBadGateway)})
		short, cancel := context.WithTimeout(ctx, writeDeadline)
		b, err := r.Connector.Orders(short)
		cancel()
		r.Server.Heal()
		if r.heard(err) == nil && b.Complete {
			return fmt.Errorf("Orders with request %d failing: %d orders and complete", i+1, len(b.Orders))
		}
	}
	return nil
}

func caseCancelFinished(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	q := r.resting()
	p, err := r.rest(ctx, q)
	if err != nil {
		return err
	}
	r.Broker.SetPrice(r.Symbol, *q.Price, *q.Price)
	o, err := r.cancel(ctx, p.ID)
	if err != nil {
		return err
	}
	if s := o.Status(); s != "rejected" && s != "uncertain" {
		return fmt.Errorf("cancelling a filled order said %s", s)
	}
	_, err = r.settled(ctx, q.Reference, connector.StateFilled)
	return err
}

func (r *Rig) modify(ctx context.Context, q connector.ModifyRequest) error {
	m, err := optional[connector.Modifier](r.Connector, "Modify")
	if err != nil {
		return err
	}
	q.Reference = r.ref()
	o, err := r.call(ctx, writeDeadline, func(ctx context.Context) connector.Outcome { return m.Modify(ctx, q) })
	if err == nil && o.Status() != "uncertain" {
		err = fmt.Errorf("Modify said %s (%s), want uncertain: the platform reads it back", o.Status(), o.Text())
	}
	return err
}

func caseModifyPosition(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	bid, _, tenth := r.prices()
	sl, tp := add(bid, tenth.Neg()), add(bid, tenth)
	lower := add(sl, tenth.Neg())
	q := r.market(connector.Buy)
	q.SL, q.TP = &sl, &tp
	if _, err := r.open(ctx, q); err != nil {
		return err
	}
	for _, step := range []struct {
		change connector.ModifyRequest
		sl, tp *connector.Decimal
	}{
		{connector.ModifyRequest{SL: &lower}, &lower, &tp},
		{connector.ModifyRequest{SL: &lower}, &lower, &tp}, // again: nothing to change is no failure
		{connector.ModifyRequest{ClearTP: true}, &lower, nil},
		{connector.ModifyRequest{SL: &sl, TP: &tp}, &sl, &tp},
		{connector.ModifyRequest{ClearSL: true, ClearTP: true}, nil, nil},
	} {
		step.change.TargetKind, step.change.TargetID = connector.TargetPosition, r.Symbol
		if err := r.modify(ctx, step.change); err != nil {
			return err
		}
		p, err := r.position(ctx)
		if err != nil {
			return err
		}
		if !same(p.SL, step.sl) || !same(p.TP, step.tp) {
			return fmt.Errorf("after %+v the stops are %v and %v, want %v and %v", step.change, p.SL, p.TP, step.sl, step.tp)
		}
	}
	return nil
}

func caseModifyOrder(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	_, ask, tenth := r.prices()
	for _, kind := range []connector.OrderKind{connector.Limit, connector.Stop} {
		q := r.resting()
		q.Kind = kind
		if kind == connector.Stop {
			price := add(ask, tenth)
			q.Price = &price
		}
		sl := add(*q.Price, add(tenth, tenth).Neg())
		tp := add(*q.Price, add(tenth, tenth))
		q.SL, q.TP = &sl, &tp
		p, err := r.rest(ctx, q)
		if err != nil {
			return err
		}
		moved := add(*q.Price, tenth.Neg())
		if kind == connector.Stop {
			moved = add(*q.Price, tenth)
		}
		target := connector.ModifyRequest{TargetKind: connector.TargetOrder, TargetID: p.ID}
		first, second := target, target
		first.Price, q.Price = &moved, &moved
		if err := r.modify(ctx, first); err != nil {
			return fmt.Errorf("%s: %w", kind, err)
		}
		if _, err := r.pending(ctx, q); err != nil {
			return fmt.Errorf("%s with a new price: %w", kind, err)
		}
		second.ClearSL, q.SL = true, nil
		if err := r.modify(ctx, second); err != nil {
			return fmt.Errorf("%s: %w", kind, err)
		}
		if _, err := r.pending(ctx, q); err != nil {
			return fmt.Errorf("%s without its stop loss: %w", kind, err)
		}
	}
	return nil
}

func caseStopLoss(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	bid, _, tenth := r.prices()
	sl := add(bid, tenth.Neg())
	q := r.market(connector.Buy)
	q.SL = &sl
	if _, err := r.open(ctx, q); err != nil {
		return err
	}
	r.Broker.SetPrice(r.Symbol, sl, sl)
	return errors.Join(r.flat(ctx), r.sameDeals(ctx))
}

// deals reads every page since a time.
func (r *Rig) deals(ctx context.Context, since time.Time, cursor string) ([]connector.Deal, string, error) {
	var out []connector.Deal
	for range 200 {
		p, err := r.Connector.Deals(ctx, since, cursor)
		if r.heard(err) != nil {
			return out, cursor, fmt.Errorf("Deals: %w", err)
		}
		if p.NextCursor == "" {
			return out, cursor, errors.New("Deals: no cursor")
		}
		out, cursor = append(out, p.Deals...), p.NextCursor
		if !p.HasMore {
			return out, cursor, nil
		}
	}
	return out, cursor, errors.New("Deals: more than 200 pages")
}

func (r *Rig) sameDeals(ctx context.Context) error {
	got, _, err := r.deals(ctx, time.Now().Add(-time.Hour), "")
	if err != nil {
		return err
	}
	return compareDeals(got, r.Broker.Fills())
}

func compareDeals(got []connector.Deal, want []Fill) error {
	byID := map[string]connector.Deal{}
	for _, d := range got {
		if _, twice := byID[d.ID]; twice {
			return fmt.Errorf("the deal %s came twice", d.ID)
		}
		byID[d.ID] = d
	}
	if len(got) != len(want) {
		return fmt.Errorf("%d deals, the broker has %d", len(got), len(want))
	}
	for _, f := range want {
		d, ok := byID[f.ID]
		entry := connector.EntryIn
		if f.Closed.Sign() > 0 {
			entry = connector.EntryOut
			if !f.Closed.Equal(f.Volume) {
				entry = connector.EntryInOut
			}
		}
		switch {
		case !ok:
			return fmt.Errorf("the fill %s is missing", f.ID)
		case d.OrderID != f.OrderID || d.PositionID != f.Symbol || d.Symbol != f.Symbol || d.Side != f.Side || !d.Volume.Equal(f.Volume) || !d.Price.Equal(f.Price) || d.Reference != f.Reference || d.Time.Sub(f.Time).Abs() > time.Second:
			return fmt.Errorf("deal %+v, the broker has %+v", d, f)
		case d.Entry != entry:
			return fmt.Errorf("the deal %s is %q, want %q", d.ID, d.Entry, entry)
		case d.Swap == nil || d.Profit == nil:
			return fmt.Errorf("the deal %s has no swap or no profit: the risk engine cannot use the account", d.ID)
		case !d.Profit.Equal(f.Profit):
			return fmt.Errorf("the deal %s has the profit %s, the broker booked %s", d.ID, *d.Profit, f.Profit)
		case !d.Fee.Equal(f.Fee.Neg()):
			return fmt.Errorf("the deal %s has the fee %s; a cost is negative: want %s", d.ID, d.Fee, f.Fee.Neg())
		}
	}
	return nil
}

// trade makes fills at the broker that the connector did not send.
func (r *Rig) trade(pairs int) error {
	for range pairs {
		for _, side := range []connector.Side{connector.Buy, connector.Sell} {
			if _, err := r.Broker.Submit(Order{Reference: r.ref(), Symbol: r.Symbol, Side: side, Kind: connector.Market, Volume: half(r.Volume)}); err != nil {
				return err
			}
		}
	}
	return nil
}

func caseDeals(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	if err := r.trade(60); err != nil {
		return err
	}
	since := time.Now().Add(-time.Hour)
	all, cursor, err := r.deals(ctx, since, "")
	if err != nil {
		return err
	}
	if err := compareDeals(all, r.Broker.Fills()); err != nil {
		return err
	}
	// later polls start at the cursor; a deal may come again, never be missed
	for range 3 {
		if err := r.trade(1); err != nil {
			return err
		}
		var more []connector.Deal
		if more, cursor, err = r.deals(ctx, since, cursor); err != nil {
			return err
		}
		for _, d := range more {
			if !slices.ContainsFunc(all, func(x connector.Deal) bool { return x.ID == d.ID }) {
				all = append(all, d)
			}
		}
		if err := compareDeals(all, r.Broker.Fills()); err != nil {
			return fmt.Errorf("a later poll: %w", err)
		}
	}
	// a history of days comes back whole
	r.Broker.Age(20 * 24 * time.Hour)
	if err := r.trade(1); err != nil {
		return err
	}
	if all, _, err = r.deals(ctx, time.Now().Add(-25*24*time.Hour), ""); err != nil {
		return err
	}
	return compareDeals(all, r.Broker.Fills())
}

func caseDealsIncomplete(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	if err := r.trade(60); err != nil {
		return err
	}
	since := time.Now().Add(-time.Hour)
	for skip := range 3 {
		var all []connector.Deal
		cursor, failed := "", false
		r.Server.Inject(Fault{Skip: skip, Before: Status(http.StatusBadGateway)})
		for {
			p, err := r.Connector.Deals(ctx, since, cursor)
			if r.heard(err) != nil {
				if failed {
					return fmt.Errorf("Deals failed twice: %w", err)
				}
				failed = true
				continue // the platform asks again with the same cursor
			}
			all, cursor = append(all, p.Deals...), p.NextCursor
			if !p.HasMore {
				break
			}
		}
		r.Server.Heal()
		if err := compareDeals(all, r.Broker.Fills()); err != nil {
			return fmt.Errorf("with request %d failing: %w", skip+1, err)
		}
	}
	return nil
}

func caseBalanceOps(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	ops, err := optional[connector.BalanceOpsProvider](r.Connector, "BalanceOps")
	if err != nil {
		return err
	}
	r.Broker.Move(connector.Deposit, "", connector.MustDecimal("250"))
	r.Broker.Move(connector.Withdrawal, "", connector.MustDecimal("-40.5"))
	if err := r.trade(60); err != nil { // trades are not balance operations
		return err
	}
	for range 60 {
		r.Broker.Move(connector.Interest, r.Symbol, connector.MustDecimal("-0.0125"))
	}
	since := time.Now().Add(-time.Hour)
	got, err := ops.BalanceOps(ctx, since)
	if r.heard(err) != nil || !got.Complete || got.Source == connector.SourceNone || got.CoveredFrom.After(since) {
		return fmt.Errorf("BalanceOps: source %q, complete %t, from %s, %v", got.Source, got.Complete, got.CoveredFrom, err)
	}
	want := r.Broker.Movements()
	if len(got.Ops) != len(want) {
		return fmt.Errorf("BalanceOps: %d operations, the broker has %d", len(got.Ops), len(want))
	}
	seen := map[string]bool{}
	for _, w := range want {
		i := slices.IndexFunc(got.Ops, func(o connector.BalanceOp) bool { return o.ID == w.ID })
		if i < 0 || seen[w.ID] || !got.Ops[i].Amount.Equal(w.Amount) || got.Ops[i].Currency == "" {
			return fmt.Errorf("BalanceOps: %+v is missing or different", w)
		}
		if k := got.Ops[i].Kind; w.Symbol == "" && k != w.Kind {
			return fmt.Errorf("BalanceOps: %s is a %s, want a %s", w.ID, k, w.Kind)
		}
		seen[w.ID] = true
	}
	before := len(r.Server.Requests())
	if _, err := ops.BalanceOps(ctx, since); err != nil {
		return err
	}
	for i := range len(r.Server.Requests()) - before {
		r.Server.Inject(Fault{Skip: i, Times: -1, Before: Status(http.StatusBadGateway)})
		short, cancel := context.WithTimeout(ctx, writeDeadline)
		got, err := ops.BalanceOps(short, since)
		cancel()
		r.Server.Heal()
		if r.heard(err) == nil && got.Complete {
			return fmt.Errorf("BalanceOps with request %d failing is complete", i+1)
		}
	}
	return nil
}

func caseBars(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	bars, err := optional[connector.BarsProvider](r.Connector, "Bars")
	if err != nil {
		return err
	}
	for _, tf := range []connector.Timeframe{connector.M1, connector.H1, connector.D1} {
		end := time.Now()
		start := end.Add(-300 * tf.Duration())
		got, err := bars.Bars(ctx, r.Symbol, tf, start, end)
		if r.heard(err) != nil {
			return fmt.Errorf("Bars %s: %w", tf, err)
		}
		if len(got) < 298 || len(got) > 301 {
			return fmt.Errorf("Bars %s: %d bars of about 300", tf, len(got))
		}
		for i, b := range got {
			switch {
			case b.Time.Before(start) || !b.Time.Before(end) || b.Time.Add(tf.Duration()).After(time.Now().Add(time.Second)):
				return fmt.Errorf("Bars %s: %s is outside the window or not completed", tf, b.Time)
			case i > 0 && !b.Time.After(got[i-1].Time):
				return fmt.Errorf("Bars %s: %s comes after %s", tf, b.Time, got[i-1].Time)
			case b.High.Cmp(b.Low) < 0 || b.Open.Sign() <= 0:
				return fmt.Errorf("Bars %s: %+v", tf, b)
			}
		}
	}
	return nil
}

func caseOutage(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	for _, away := range []http.HandlerFunc{Drop, Status(http.StatusServiceUnavailable), Status(http.StatusOK)} {
		r.Server.Inject(Fault{Before: away, Times: -1})
		if ps, err := r.Connector.Positions(ctx); r.heard(err) == nil {
			return fmt.Errorf("Positions while the broker is away: %v, want an error", ps)
		}
		if a, err := r.Connector.Account(ctx); r.heard(err) == nil {
			return fmt.Errorf("Account while the broker is away: %+v, want an error", a)
		}
		r.Server.Heal()
		if err := r.flat(ctx); err != nil {
			return err
		}
	}
	return nil
}

func caseConcurrent(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	var wg sync.WaitGroup
	errs := make(chan error, 100)
	for i := range 4 {
		wg.Go(func() {
			for range 5 {
				var err error
				switch i {
				case 0:
					_, err = r.Connector.Account(ctx)
				case 1:
					_, err = r.Connector.Positions(ctx)
				case 2:
					_, err = r.Connector.Orders(ctx)
				case 3:
					_, err = r.Connector.Session(ctx)
				}
				if err != nil {
					errs <- err
				}
			}
		})
	}
	for range 3 {
		if _, err := r.place(ctx, r.market(connector.Buy)); err != nil {
			errs <- err
		}
	}
	wg.Wait()
	close(errs)
	var all error
	for err := range errs {
		all = errors.Join(all, err)
	}
	return all
}

func caseDisconnect(ctx context.Context, r *Rig) error {
	if err := r.Connector.Disconnect(ctx); err != nil {
		return fmt.Errorf("before Connect: %w", err)
	}
	if err := r.connect(ctx); err != nil {
		return err
	}
	r.Server.Inject(Fault{Delay: time.Second, Times: -1})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = r.Connector.Positions(ctx)
	}()
	time.Sleep(50 * time.Millisecond)
	begin := time.Now()
	for range 2 {
		if err := r.Connector.Disconnect(ctx); err != nil {
			return err
		}
	}
	if d := time.Since(begin); d > 1500*time.Millisecond {
		return fmt.Errorf("Disconnect took %s", d)
	}
	<-done
	r.Server.Heal()
	if s, err := r.Connector.Session(ctx); r.heard(err) != nil || s.State == connector.Connected {
		return fmt.Errorf("Session after Disconnect: %+v, %v", s, err)
	}
	if err := r.connect(ctx); err != nil {
		return fmt.Errorf("again: %w", err)
	}
	return nil
}
