package testkit

import (
	"context"
	"errors"
	"fmt"
	"math/big"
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
		{"many-fills", "An order that fills in many parts is reported with all of them.", caseManyFills},
		{"fills-while-resting", "An order that filled in part goes on resting with what is left.", caseRestingPart},
		{"triggered-stop", "A stop order that triggered is found by its reference.", caseTriggered},
		{"unsupported", "A kind or time in force that is not supported is Rejected and never sent.", caseUnsupported},
		{"stop-loss-with-order", "The stop loss goes with the order, not after it.", caseStopLossWithOrder},
		{"reference-twice", "Every order that carries the reference is found.", caseReferenceTwice},
		{"connect-incomplete", "A sign-in that failed in part is an error: no refused login and no unchecked key.", caseConnectIncomplete},
		{"changes-lost", "A cancel or change without a clear answer is Uncertain and is sent once.", caseChangesLost},
		{"old-orders", "Orders of weeks ago are found, or Find says that it did not look that far.", caseOld},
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
	fault func(r *Rig) Fault
	live  bool // the broker did it
}

var lost = []loss{
	{"answer-lost", func(*Rig) Fault { return Fault{After: Drop} }, true},
	{"request-lost", func(*Rig) Fault { return Fault{Before: Drop} }, false},
	{"bad-gateway", func(*Rig) Fault { return Fault{Before: Status(http.StatusBadGateway)} }, false},
	{"server-error", func(*Rig) Fault { return Fault{After: Status(http.StatusInternalServerError)} }, true},
	{"garbage", func(*Rig) Fault { return Fault{After: Status(http.StatusOK)} }, true},
	{"unclear", func(r *Rig) Fault { return Fault{After: r.Unclear} }, true},
	{"unclear-lost", func(r *Rig) Fault { return Fault{Before: r.Unclear} }, false},
	{"slow", func(*Rig) Fault { return Fault{Delay: 2 * time.Second} }, true},
}

// limit is the deadline of the call that l hits.
func (l loss) limit(r *Rig) time.Duration {
	if d := l.fault(r).Delay; d > 0 {
		return d / 4
	}
	return writeDeadline
}

func (l loss) run(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	r.Broker.ReuseReferences() // sending it again would make a second order
	bid, _, tenth := r.prices()
	sl := add(bid, tenth.Neg())
	f, q := l.fault(r), r.market(connector.Buy)
	q.SL = &sl
	f.Method, f.Path = r.Place.Method, r.Place.Path
	r.Server.Inject(f)
	o, err := r.placeIn(ctx, l.limit(r), q)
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
		if _, err = r.settled(ctx, q.Reference, connector.StateFilled); err != nil {
			return err
		}
		p, err := r.position(ctx)
		if err == nil && !same(p.SL, &sl) {
			err = fmt.Errorf("the position has the stop loss %v, want %s", p.SL, sl)
		}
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
	a, err := r.reads().Account(ctx)
	if r.heard(err) != nil {
		return fmt.Errorf("Account: %w", err)
	}
	balance, equity := r.Broker.Balance()
	if w := r.Account; a.Login != w.Login || a.Server != w.Server || a.TradeMode != w.TradeMode || a.Currency != w.Currency || !a.TradingAllowed || !a.Balance.Equal(balance) || !a.Equity.Equal(equity) {
		return fmt.Errorf("Account: %+v, want %+v with balance %s and equity %s", a, r.Account, balance, equity)
	}
	specs, err := r.reads().Symbols(ctx)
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
	q, err := r.reads().Quotes(ctx, []string{r.Symbol})
	if r.heard(err) != nil || len(q) != 1 {
		return fmt.Errorf("Quotes: %d quotes, %w", len(q), err)
	}
	if q[0].Symbol != r.Symbol || !q[0].Bid.Equal(bid) || !q[0].Ask.Equal(ask) || q[0].DataQuality != connector.Fresh {
		return fmt.Errorf("Quotes: %+v, the broker has %s and %s", q[0], bid, ask)
	}
	if err := r.quoteTime(ctx, q[0]); err != nil {
		return err
	}
	return r.flat(ctx)
}

// quoteTime: the time of a quote is that of the last price change, never of the
// call. The platform finds a price feed that stands still by it.
func (r *Rig) quoteTime(ctx context.Context, first connector.Quote) error {
	select { // some brokers have whole seconds
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(1100 * time.Millisecond):
	}
	read := func() (connector.Quote, error) {
		q, err := r.reads().Quotes(ctx, []string{r.Symbol})
		if r.heard(err) != nil || len(q) != 1 {
			return connector.Quote{}, fmt.Errorf("Quotes: %d quotes, %w", len(q), err)
		}
		return q[0], nil
	}
	same, err := read()
	if err != nil {
		return err
	}
	if first.Time.IsZero() || !same.Time.Equal(first.Time) {
		return fmt.Errorf("Quotes: the time went from %s to %s though the price did not change", first.Time, same.Time)
	}
	bid, ask, tick := r.prices()
	r.Broker.SetPrice(r.Symbol, add(bid, tick), add(ask, tick))
	var moved connector.Quote
	for range 20 { // one that is sent its prices may need a moment
		if moved, err = read(); err != nil {
			return err
		}
		if moved.Bid.Equal(add(bid, tick)) {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !moved.Time.After(first.Time) || !moved.Bid.Equal(add(bid, tick)) {
		return fmt.Errorf("Quotes: %+v after the price changed, it was %+v", moved, first)
	}
	return nil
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
	a, err := r.reads().Account(ctx)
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
	if _, err := r.open(ctx, r.market(connector.Buy)); err != nil {
		return err
	}
	// one that does not show while the call lasts, and fills after
	r.Broker.HoldNext(1 << 20)
	q := r.market(connector.Buy)
	o, err := r.place(ctx, q)
	if err != nil {
		return err
	}
	if err := r.orderIs(o, q.Reference, "uncertain"); err != nil {
		return fmt.Errorf("an order that was received and does not show yet: %w", err)
	}
	r.Broker.Release()
	_, err = r.settled(ctx, q.Reference, connector.StateFilled)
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
		_, err = r.settled(ctx, q.Reference, connector.StateCancelled)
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

// stop is a buy stop a tenth above the price.
func (r *Rig) stop() connector.OrderRequest {
	_, ask, tenth := r.prices()
	q, price := r.resting(), add(ask, tenth)
	q.Kind, q.Price = connector.Stop, &price
	return q
}

func caseManyFills(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	const parts = 120 // more than one page
	q := r.market(connector.Buy)
	for _, in := range r.Broker.Instruments() {
		if in.Symbol == r.Symbol {
			q.Volume = mul(in.Step, connector.DecimalFromInt(parts))
		}
	}
	r.Broker.SplitNext(parts)
	p, err := r.open(ctx, q)
	if err != nil {
		return err
	}
	if n := len(r.Broker.Fills()); n != parts {
		return fmt.Errorf("the rig fills in %d parts, want %d", n, parts)
	}
	r.Broker.SplitNext(parts)
	c := r.closing(p, p.Volume)
	o, err := r.close(ctx, c)
	if err == nil {
		err = r.orderIs(o, c.Reference, "filled", "uncertain")
	}
	if err == nil {
		_, err = r.settled(ctx, c.Reference, connector.StateFilled)
	}
	return errors.Join(err, r.flat(ctx), r.sameDeals(ctx))
}

func caseRestingPart(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	q := r.resting()
	p, err := r.rest(ctx, q)
	if err != nil {
		return err
	}
	if err := r.Broker.FillPart(q.Reference, half(r.Volume)); err != nil {
		return err
	}
	if _, err := r.settled(ctx, q.Reference, connector.StateWorking, connector.StatePartiallyFilled); err != nil {
		return err
	}
	if failed, wrong := r.book(ctx); failed != nil || wrong != nil {
		return errors.Join(failed, wrong)
	}
	o, err := r.cancel(ctx, p.ID)
	if err == nil && o.Status() != "uncertain" {
		err = fmt.Errorf("cancelling said %s (%s), want uncertain", o.Status(), o.Text())
	}
	if err == nil {
		// "partially filled" would mean that the rest may still fill
		_, err = r.settled(ctx, q.Reference, connector.StateCancelled)
	}
	if err != nil {
		return err
	}
	// a limit order at the price that fills in part at once
	_, ask, _ := r.prices()
	q = r.resting()
	q.Price = &ask
	r.Broker.FillNext(half(r.Volume))
	if o, err = r.place(ctx, q); err == nil {
		err = r.orderIs(o, q.Reference, "uncertain") // the rest still works
	}
	if err == nil {
		_, err = r.settled(ctx, q.Reference, connector.StateWorking, connector.StatePartiallyFilled)
	}
	return err
}

func caseTriggered(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	q := r.stop()
	if _, err := r.rest(ctx, q); err != nil {
		return err
	}
	r.Broker.SetPrice(r.Symbol, *q.Price, *q.Price)
	if _, err := r.settled(ctx, q.Reference, connector.StateFilled); err != nil {
		return err
	}
	return r.sameDeals(ctx)
}

func caseUnsupported(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	bid, _, tenth := r.prices()
	kinds := []connector.OrderKind{connector.Market, connector.Limit, connector.Stop, connector.StopLimit, "trailing"}
	tifs := []connector.TimeInForce{connector.GTC, connector.IOC, connector.FOK, connector.Day, connector.GTD, "gtx"}
	for _, supported := range []bool{false, true} {
		for _, kind := range kinds {
			for _, tif := range tifs {
				if supported != (slices.Contains(r.Kinds, kind) && slices.Contains(r.TIFs, tif)) {
					continue
				}
				q := r.resting()
				q.Kind, q.TIF = kind, tif
				switch kind {
				case connector.Market:
					q.Price = nil
				case connector.Stop:
					q.Price = r.stop().Price
				case connector.StopLimit:
					trigger := add(bid, tenth)
					q.StopPrice = &trigger
				}
				if tif == connector.GTD {
					q.ExpiresAt = time.Now().Add(time.Hour)
				}
				o, err := r.place(ctx, q)
				if err != nil {
					return err
				}
				if n := r.Server.Count(r.Place.Method, r.Place.Path); !supported && (o.Status() != "rejected" || n != 0) {
					return fmt.Errorf("%s %s: %s with %d orders sent, want rejected and none", kind, tif, o.Status(), n)
				}
				if kind == connector.Limit && (tif == connector.IOC || tif == connector.FOK) && len(r.working()) > 0 {
					return fmt.Errorf("%s %s rests at the broker", kind, tif)
				}
				for _, x := range r.working() {
					if err := r.Broker.Cancel(x.ID); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// working are the orders that rest at the broker.
func (r *Rig) working() []Order {
	return slices.DeleteFunc(r.Broker.Orders(), func(o Order) bool { return o.State != connector.StateWorking })
}

func caseStopLossWithOrder(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	bid, _, tenth := r.prices()
	far := add(tenth, tenth)
	for _, q := range []connector.OrderRequest{r.market(connector.Buy), r.resting(), r.stop()} {
		price := bid
		if q.Price != nil {
			price = *q.Price
		}
		sl, tp := add(price, far.Neg()), add(price, far)
		q.SL, q.TP = &sl, &tp
		r.Server.Inject(Fault{Method: http.MethodPost, Skip: 1, Times: -1, Before: Drop})
		if _, err := r.place(ctx, q); err != nil {
			return err
		}
		r.Server.Heal()
		orders := r.Broker.Orders()
		i := slices.IndexFunc(orders, func(o Order) bool { return o.Reference == q.Reference })
		if i < 0 {
			return fmt.Errorf("the %s order did not arrive", q.Kind)
		}
		if o := orders[i]; !same(o.SL, &sl) || !same(o.TP, &tp) {
			return fmt.Errorf("with every request after it lost, the %s order has the stop loss %v and the take profit %v, want %s and %s", q.Kind, o.SL, o.TP, sl, tp)
		}
	}
	return nil
}

func caseReferenceTwice(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	r.Broker.ReuseReferences()
	q := r.market(connector.Buy)
	if _, err := r.open(ctx, q); err != nil {
		return err
	}
	rest := r.resting()
	o, err := r.Broker.Submit(Order{Reference: q.Reference, Symbol: r.Symbol, Side: connector.Buy, Kind: connector.Limit, Volume: r.Volume, Price: rest.Price})
	if err != nil {
		return err
	}
	if err := r.Broker.Cancel(o.ID); err != nil {
		return err
	}
	f, err := r.find(ctx, q.Reference, time.Now().Add(-time.Hour))
	if err != nil {
		return nil // "I cannot tell" is safe
	}
	var all []connector.Execution
	for _, x := range f.Orders {
		all = append(all, x.Executions...)
	}
	if err := sameExecutions(all, r.Broker.Fills()); err != nil {
		return fmt.Errorf("Find of a reference with a filled and a cancelled order: %+v: %w", f, err)
	}
	return nil
}

func caseConnectIncomplete(ctx context.Context, r *Rig) error {
	r.Broker.SetKey(Key{Withdraw: true})
	return r.eachFault(ctx, "Connect", func(ctx context.Context) (failed, wrong error) {
		s, err := timed(ctx, func(ctx context.Context) (connector.Session, error) { return r.Connector.Connect(ctx, r.Env) })
		switch {
		case r.heard(err) != nil || s.State == connector.Reconnecting:
			return errors.Join(errors.New("not connected"), err), nil
		case s.State != connector.Connected || s.CloseOnly != connector.KeyCanWithdraw:
			return nil, fmt.Errorf("%+v for a key that can withdraw", s)
		}
		return nil, nil
	})
}

func caseChangesLost(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	bid, _, tenth := r.prices()
	if _, err := r.open(ctx, r.market(connector.Buy)); err != nil {
		return err
	}
	count := func(es ...Endpoint) (n int) {
		for _, e := range es {
			n += r.Server.Count(e.Method, e.Path)
		}
		return n
	}
	m, _ := r.Connector.(connector.Modifier)
	for i, l := range lost {
		inject := func(es ...Endpoint) {
			for _, e := range es {
				f := l.fault(r)
				f.Method, f.Path = e.Method, e.Path
				r.Server.Inject(f)
			}
		}
		q := r.resting()
		p, err := r.rest(ctx, q)
		if err != nil {
			return err
		}
		if m != nil {
			sl := add(bid, tenth.Neg())
			for range i { // another one each time
				sl = add(sl, div(tenth, connector.DecimalFromInt(10)).Neg())
			}
			sl = r.onTick(sl)
			lower := r.onTick(add(*q.Price, div(tenth, connector.DecimalFromInt(10)).Neg()))
			for _, c := range []connector.ModifyRequest{{TargetKind: connector.TargetPosition, TargetID: r.Symbol, SL: &sl}, {TargetKind: connector.TargetOrder, TargetID: p.ID, Price: &lower}} {
				before := count(r.Modify...)
				inject(r.Modify...)
				err := r.modifyIn(ctx, l.limit(r), m, c)
				r.Server.Heal()
				if err != nil {
					return fmt.Errorf("%s: changing the %s: %w", l.name, c.TargetKind, err)
				}
				if n := count(r.Modify...) - before; n != 1 {
					return fmt.Errorf("%s: the change of the %s was sent %d times, want once", l.name, c.TargetKind, n)
				}
			}
		}
		before := count(r.Cancel)
		inject(r.Cancel)
		o, err := r.cancelIn(ctx, l.limit(r), p.ID)
		r.Server.Heal()
		if err != nil {
			return err
		}
		if n := count(r.Cancel) - before; o.Status() != "uncertain" || n != 1 {
			return fmt.Errorf("%s: cancelling said %s (%s) and was sent %d times, want uncertain and once", l.name, o.Status(), o.Text(), n)
		}
	}
	return nil
}

// onTick rounds a price down to the tick.
func (r *Rig) onTick(d connector.Decimal) connector.Decimal {
	for _, in := range r.Broker.Instruments() {
		if in.Symbol == r.Symbol {
			steps := new(big.Rat).Quo(d.Rat(), in.Tick.Rat())
			return decimal(new(big.Rat).Mul(new(big.Rat).SetInt(new(big.Int).Quo(steps.Num(), steps.Denom())), in.Tick.Rat()))
		}
	}
	return d
}

func caseOld(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	type old struct {
		ref   string
		state connector.OrderState
	}
	var all []old
	for range 2 {
		market, stop, limit := r.market(connector.Buy), r.stop(), r.resting()
		if _, err := r.open(ctx, market); err != nil {
			return err
		}
		if _, err := r.rest(ctx, stop); err != nil {
			return err
		}
		bid, ask, _ := r.prices()
		r.Broker.SetPrice(r.Symbol, *stop.Price, *stop.Price)
		r.Broker.SetPrice(r.Symbol, bid, ask)
		if _, err := r.rest(ctx, limit); err != nil {
			return err
		}
		all = append(all, old{market.Reference, connector.StateFilled}, old{stop.Reference, connector.StateFilled}, old{limit.Reference, connector.StateWorking})
		r.Broker.Age(10 * 24 * time.Hour)
	}
	since := time.Now().Add(-25 * 24 * time.Hour)
	for _, o := range all {
		f, err := r.find(ctx, o.ref, since)
		if err != nil || f.CoveredFrom.After(since) && len(f.Orders) == 0 {
			continue
		}
		if len(f.Orders) != 1 || f.Orders[0].State != o.state {
			return fmt.Errorf("Find of a %s order of weeks ago: %+v", o.state, f)
		}
		if err := r.sameFills(f.Orders[0]); err != nil {
			return err
		}
	}
	return nil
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
	_, err = r.reads().Positions(ctx)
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
		// It moves while the session is up. The broker may refuse the first order
		// for its time, if nothing is live then; the next one works.
		r.Broker.Drift(d / 2)
		first := r.market(connector.Buy)
		o, err := r.place(ctx, first)
		if err != nil {
			return err
		}
		if r.ordersOf(first.Reference) == 0 {
			err = r.orderIs(o, first.Reference, "rejected", "uncertain")
		} else {
			_, err = r.settled(ctx, first.Reference, connector.StateFilled)
		}
		if err != nil {
			return fmt.Errorf("clock %s: %w", d, err)
		}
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
		if q, err := r.reads().Quotes(ctx, []string{r.Symbol}); r.heard(err) != nil || len(q) != 1 || q[0].DataQuality != connector.Fresh {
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
	for _, back := range []time.Duration{time.Minute, r.Window, 10 * 365 * 24 * time.Hour} {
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
	if _, err := r.settled(ctx, part.Reference, connector.StateCancelled); err != nil {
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
	if len(f.Orders) != 1 || f.Orders[0].State != connector.StateCancelled {
		return fmt.Errorf("Find of a forgotten order that filled half: %+v, want it cancelled with its fills", f)
	}
	if err := r.sameFills(f.Orders[0]); err != nil {
		return err
	}
	return r.eachFault(ctx, "Find of a forgotten order that filled", func(ctx context.Context) (failed, wrong error) {
		f, err := r.find(ctx, part.Reference, since)
		switch {
		case err != nil || f.CoveredFrom.After(since) && len(f.Orders) == 0:
			return errors.Join(errors.New("not covered"), err), nil
		case len(f.Orders) != 1:
			return nil, fmt.Errorf("%+v", f)
		}
		return nil, r.sameFills(f.Orders[0])
	})
}

func caseFindIncomplete(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	filled, limit := r.market(connector.Buy), r.resting()
	if _, err := r.open(ctx, filled); err != nil {
		return err
	}
	if _, err := r.rest(ctx, limit); err != nil {
		return err
	}
	stop := r.stop()
	if _, err := r.rest(ctx, stop); err != nil {
		return err
	}
	since := time.Now().Add(-r.Window)
	for _, c := range []struct {
		what, ref string
		state     connector.OrderState // "" when there is no such order
	}{{"a filled order", filled.Reference, connector.StateFilled}, {"a resting limit order", limit.Reference, connector.StateWorking},
		{"a resting stop order", stop.Reference, connector.StateWorking}, {"an unknown reference", r.ref(), ""}} {
		if err := r.eachFault(ctx, "Find of "+c.what, func(ctx context.Context) (failed, wrong error) {
			f, err := r.find(ctx, c.ref, since)
			switch {
			case err != nil:
				return err, nil
			case f.CoveredFrom.After(since) && len(f.Orders) == 0:
				return nil, nil // it says that it did not look that far
			case c.state == "" && len(f.Orders) == 0:
				return nil, nil
			case len(f.Orders) != 1 || f.Orders[0].State != c.state:
				return nil, fmt.Errorf("%+v", f)
			}
			return nil, r.sameFills(f.Orders[0])
		}); err != nil {
			return err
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
	taken := r.resting()
	if _, err := r.rest(ctx, taken); err != nil {
		return err
	}
	p, err := r.open(ctx, r.market(connector.Buy))
	if err != nil {
		return err
	}
	q := r.closing(p, half(p.Volume))
	q.Reference = taken.Reference
	o, err := r.close(ctx, q)
	if err != nil {
		return err
	}
	if o.Status() != "uncertain" {
		return fmt.Errorf("a close with a duplicate reference is %s (%s), want uncertain", o.Status(), o.Text())
	}
	r.Broker.ReuseReferences() // sending it again would close more
	// one that does not show while the call lasts, and fills after
	r.Broker.HoldNext(1 << 20)
	q = r.closing(p, half(p.Volume))
	if o, err = r.close(ctx, q); err == nil {
		err = r.orderIs(o, q.Reference, "uncertain")
	}
	if err != nil {
		return fmt.Errorf("a close that was received and does not show yet: %w", err)
	}
	r.Broker.Release()
	if _, err := r.settled(ctx, q.Reference, connector.StateFilled); err != nil {
		return err
	}
	for _, l := range lost {
		if _, err := r.open(ctx, r.market(connector.Buy)); err != nil {
			return err
		}
		want := r.Broker.Positions()[0].Volume
		sent := r.Server.Count(r.Place.Method, r.Place.Path)
		f, q := l.fault(r), r.closing(p, half(r.Volume))
		f.Method, f.Path = r.Place.Method, r.Place.Path
		r.Server.Inject(f)
		o, err := r.closeIn(ctx, l.limit(r), q)
		if err != nil {
			return err
		}
		allowed := []string{"uncertain"}
		if l.live {
			allowed = append(allowed, "filled")
		}
		if err := r.orderIs(o, q.Reference, allowed...); err != nil {
			return fmt.Errorf("%s: %w", l.name, err)
		}
		if l.live {
			if _, err := r.settled(ctx, q.Reference, connector.StateFilled); err != nil {
				return fmt.Errorf("%s: %w", l.name, err)
			}
			want = add(want, half(r.Volume).Neg())
		}
		if n := r.Server.Count(r.Place.Method, r.Place.Path) - sent; n != 1 {
			return fmt.Errorf("%s: the close was sent %d times", l.name, n)
		}
		if left := r.Broker.Positions(); len(left) != 1 || !left[0].Volume.Equal(want) {
			return fmt.Errorf("%s: the position is %+v, want %s", l.name, left, want)
		}
	}
	return nil
}

func (r *Rig) cancel(ctx context.Context, id string) (connector.Outcome, error) {
	return r.cancelIn(ctx, writeDeadline, id)
}

func (r *Rig) cancelIn(ctx context.Context, limit time.Duration, id string) (connector.Outcome, error) {
	return r.call(ctx, limit, func(ctx context.Context) connector.Outcome {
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
	if err := r.crowd(); err != nil {
		return err
	}
	return errors.Join(r.book(ctx))
}

// crowd rests many orders at the broker, limits and stops.
func (r *Rig) crowd() error {
	for i := range 70 {
		q := r.resting()
		if i >= 60 {
			q = r.stop()
		}
		if _, err := r.Broker.Submit(Order{Reference: q.Reference, Symbol: q.Symbol, Side: q.Side, Kind: q.Kind, Volume: half(q.Volume), Price: q.Price}); err != nil {
			return err
		}
	}
	return nil
}

// book compares the pending orders with the broker's.
func (r *Rig) book(ctx context.Context) (failed, wrong error) {
	b, err := r.reads().Orders(ctx)
	if r.heard(err) != nil || !b.Complete {
		return errors.Join(errors.New("Orders: not complete"), err), nil
	}
	want := map[string]Order{}
	for _, o := range r.Broker.Orders() {
		if o.State == connector.StateWorking {
			want[o.ID] = o
		}
	}
	if len(b.Orders) != len(want) {
		return nil, fmt.Errorf("Orders: %d orders and complete, the broker has %d", len(b.Orders), len(want))
	}
	for _, o := range b.Orders {
		w, ok := want[o.ID]
		if !ok || o.Reference != w.Reference || o.Kind != w.Kind || !o.Volume.Equal(w.Open()) || !o.Price.Equal(*w.Price) || !same(o.SL, w.SL) || !same(o.TP, w.TP) {
			return nil, fmt.Errorf("Orders: %+v, the broker has %+v with %s open", o, w, w.Open())
		}
		delete(want, o.ID)
	}
	return nil, nil
}

func caseOrdersIncomplete(ctx context.Context, r *Rig) error {
	if err := r.connect(ctx); err != nil {
		return err
	}
	if err := r.crowd(); err != nil {
		return err
	}
	return r.eachFault(ctx, "Orders", r.book)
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
	return r.modifyIn(ctx, writeDeadline, m, q)
}

func (r *Rig) modifyIn(ctx context.Context, limit time.Duration, m connector.Modifier, q connector.ModifyRequest) error {
	q.Reference = r.ref()
	o, err := r.call(ctx, limit, func(ctx context.Context) connector.Outcome { return m.Modify(ctx, q) })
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
		p, err := r.reads().Deals(ctx, since, cursor)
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
	// a history of days comes back whole, in a new session: what a connector
	// remembers of the old one has other times now
	r.Broker.Age(20 * 24 * time.Hour)
	if err := r.connect(ctx); err != nil {
		return err
	}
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
	for n, away := range []http.HandlerFunc{Status(http.StatusBadGateway), r.Unclear, r.TooMany, Drop, Status(http.StatusOK)} {
		for skip := range 3 {
			var all []connector.Deal
			cursor, failed := "", false
			r.Server.Inject(Fault{Skip: skip, Before: away})
			for {
				p, err := r.reads().Deals(ctx, since, cursor)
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
				return fmt.Errorf("with request %d failing (%d): %w", skip+1, n, err)
			}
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
	r.Broker.Age(2 * time.Hour)
	if err := r.trade(60); err != nil { // trades are not balance operations
		return err
	}
	for n := range 60 { // each its own amount, to tell them apart
		r.Broker.Move(connector.Interest, r.Symbol, connector.MustDecimal(fmt.Sprintf("-0.01%02d", n+1)))
	}
	since := time.Now().Add(-3 * time.Hour)
	read := func(ctx context.Context, since time.Time) (connector.BalanceOps, error) {
		return timed(ctx, func(ctx context.Context) (connector.BalanceOps, error) { return ops.BalanceOps(ctx, since) })
	}
	got, err := read(ctx, since)
	if r.heard(err) != nil || !got.Complete || got.Source == connector.SourceNone || got.CoveredFrom.After(since) {
		return fmt.Errorf("BalanceOps: source %q, complete %t, from %s, %v", got.Source, got.Complete, got.CoveredFrom, err)
	}
	want := r.Broker.Movements()
	if len(got.Ops) != len(want) {
		return fmt.Errorf("BalanceOps: %d operations, the broker has %d", len(got.Ops), len(want))
	}
	// The id may be the connector's own, for a broker whose ids are not unique.
	// The platform needs one for each operation, the same in every read: it
	// counts an operation with another id again.
	ids := map[string]string{} // by amount, as the connector writes it
	seen := map[string]bool{}
	for _, w := range want {
		i := slices.IndexFunc(got.Ops, func(o connector.BalanceOp) bool { return o.Amount.Equal(w.Amount) })
		if i < 0 {
			return fmt.Errorf("BalanceOps: %+v is missing", w)
		}
		o := got.Ops[i]
		if o.ID == "" || seen[o.ID] {
			return fmt.Errorf("BalanceOps: the id %q is empty or came twice", o.ID)
		}
		if o.Currency == "" || o.Time.Sub(w.Time).Abs() > time.Second || w.Symbol == "" && o.Kind != w.Kind {
			return fmt.Errorf("BalanceOps: %+v, the broker has %+v", o, w)
		}
		seen[o.ID], ids[o.Amount.String()] = true, o.ID
	}
	r.Broker.Move(connector.Deposit, "", connector.MustDecimal("75"))
	r.Broker.Move(connector.Interest, r.Symbol, connector.MustDecimal("-0.0161"))
	again, err := read(ctx, time.Now().Add(-time.Hour)) // without the first operations
	if r.heard(err) != nil || len(again.Ops) < 62 {
		return fmt.Errorf("BalanceOps, again: %d operations, %v", len(again.Ops), err)
	}
	known := 0
	for _, o := range again.Ops {
		id, ok := ids[o.Amount.String()]
		if ok && id != o.ID {
			return fmt.Errorf("BalanceOps: the operation %s has the id %s in the next read", id, o.ID)
		}
		if ok {
			known++
		}
	}
	if known < 60 {
		return fmt.Errorf("BalanceOps, again: %d of 60 operations came back as they were", known)
	}
	want = r.Broker.Movements()
	ages := time.Now().Add(-10 * 365 * 24 * time.Hour)
	if got, err := read(ctx, ages); r.heard(err) == nil && got.Complete && !got.CoveredFrom.After(ages) {
		return fmt.Errorf("BalanceOps says that it covered ten years, from %s", got.CoveredFrom)
	}
	return r.eachFault(ctx, "BalanceOps", func(ctx context.Context) (failed, wrong error) {
		got, err := read(ctx, since)
		if err != nil || !got.Complete {
			return errors.Join(errors.New("not complete"), err), nil
		}
		if len(got.Ops) != len(want) {
			return nil, fmt.Errorf("%d operations and complete, the broker has %d", len(got.Ops), len(want))
		}
		return nil, nil
	})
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
		got, err := timed(ctx, func(ctx context.Context) ([]connector.Bar, error) { return bars.Bars(ctx, r.Symbol, tf, start, end) })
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
	for _, away := range []http.HandlerFunc{Drop, Status(http.StatusServiceUnavailable), Status(http.StatusOK), r.Unclear, r.TooMany} {
		r.Server.Inject(Fault{Before: away, Times: -1})
		if ps, err := r.reads().Positions(ctx); r.heard(err) == nil {
			return fmt.Errorf("Positions while the broker is away: %v, want an error", ps)
		}
		if a, err := r.reads().Account(ctx); r.heard(err) == nil {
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
					_, err = r.reads().Account(ctx)
				case 1:
					_, err = r.reads().Positions(ctx)
				case 2:
					_, err = r.reads().Orders(ctx)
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
		_, _ = r.reads().Positions(ctx)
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
