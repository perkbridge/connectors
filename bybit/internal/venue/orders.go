package venue

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"math/big"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

const (
	pathCreate  = "/v5/order/create"
	pathAmend   = "/v5/order/amend"
	pathCancel  = "/v5/order/cancel"
	pathStops   = "/v5/position/trading-stop"
	pathOpen    = "/v5/order/realtime"
	pathHistory = "/v5/order/history"
	pathFills   = "/v5/execution/list"

	week = 7 * 24 * time.Hour // the longest window of one history request
)

// order is an order as Bybit reports it.
type order struct {
	OrderID, OrderLinkID, Symbol, Side, OrderStatus, OrderType, TimeInForce, StopOrderType, RejectReason string
	Price, Qty, CumExecQty, TriggerPrice, TakeProfit, StopLoss                                           num
	CreatedTime                                                                                          millis
}

var states = map[string]connector.OrderState{
	"New": connector.StateWorking, "PartiallyFilled": connector.StateWorking, "Untriggered": connector.StateWorking,
	"Triggered": connector.StateWorking, // on its way from a stop to a market order
	"Filled":    connector.StateFilled, "Rejected": connector.StateRejected,
	"Cancelled": connector.StateCancelled, "Deactivated": connector.StateCancelled, "PartiallyFilledCanceled": connector.StateCancelled,
}

// fill is one execution of an order.
type fill struct {
	OrderID, OrderLinkID, Symbol, ExecID    string
	ExecQty, ExecPrice, OrderQty, LeavesQty num
	ExecTime                                millis

	heard bool // from the stream, and no list has shown it yet
}

// protective are the orders that Bybit makes from a position's stop loss and
// take profit, or that a user added to a position. They only close it, and the
// platform sees the position's own stops there.
var protective = []string{"TakeProfit", "StopLoss", "TrailingStop", "PartialTakeProfit", "PartialStopLoss", "MmRateClose"}

// Orders implements connector.Connector.
func (c *Connector) Orders(ctx context.Context) (connector.Book, error) {
	api, err := c.connected()
	if err != nil {
		return connector.Book{}, err
	}
	return use(ctx, take(c, api, func(r *round) **answer[connector.Book] { return &r.orders }), func() (connector.Book, error) { return c.readOrdersNow(ctx, api) })
}

func (c *Connector) readOrders(ctx context.Context, api *client) (connector.Book, error) {
	list, err := pages[order](ctx, api, pathOpen, url.Values{"category": {"linear"}, "settleCoin": {"USDT"}, "openOnly": {"0"}, "limit": {"50"}})
	if err != nil {
		return connector.Book{}, err
	}
	b := connector.Book{Complete: true}
	pending := map[string]target{}
	for _, o := range list {
		state, known := states[o.OrderStatus]
		if known && state != connector.StateWorking || slices.Contains(protective, o.StopOrderType) || pending[o.OrderID].symbol != "" {
			continue // finished, a position's own stop, or moved to the next page while we read
		}
		if o.Qty.set && o.Qty.IsZero() {
			continue // it closes the whole position, whatever that is: a stop of the position too
		}
		p, err := pendingOrder(o)
		if err != nil {
			return connector.Book{}, err
		}
		b.Orders = append(b.Orders, p)
		pending[o.OrderID] = target{o.Symbol, o.OrderStatus == "Untriggered"}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending = pending
	return b, nil
}

func pendingOrder(o order) (connector.PendingOrder, error) {
	side, ok := sides[o.Side]
	if !ok || o.OrderID == "" || !o.Qty.set || !o.CumExecQty.set || o.CreatedTime.IsZero() {
		return connector.PendingOrder{}, fmt.Errorf("Bybit gave an incomplete order of %s", o.Symbol)
	}
	open, err := minus(o.Qty.Decimal, o.CumExecQty.Decimal)
	if err != nil {
		return connector.PendingOrder{}, err
	}
	p := connector.PendingOrder{ID: o.OrderID, Symbol: o.Symbol, Side: side, Kind: connector.Limit, Volume: open, Price: o.Price.Decimal,
		SL: o.StopLoss.price(), TP: o.TakeProfit.price(), TIF: connector.GTC, CreatedAt: o.CreatedTime.Time, Reference: o.OrderLinkID}
	switch {
	case o.OrderStatus != "Untriggered":
		if o.TimeInForce == "FOK" || o.TimeInForce == "IOC" {
			p.TIF = connector.TimeInForce(map[string]string{"FOK": "fok", "IOC": "ioc"}[o.TimeInForce])
		}
	case o.OrderType == "Market": // Bybit calls it IOC, for the market order it becomes
		p.Kind, p.Price = connector.Stop, o.TriggerPrice.Decimal
	default:
		p.Kind, p.StopPrice = connector.StopLimit, o.TriggerPrice.price()
	}
	return p, nil
}

type createBody struct {
	Category         string `json:"category"`
	Symbol           string `json:"symbol"`
	Side             string `json:"side"`
	OrderType        string `json:"orderType"`
	Qty              string `json:"qty"`
	Price            string `json:"price,omitempty"`
	TimeInForce      string `json:"timeInForce"`
	OrderLinkID      string `json:"orderLinkId"`
	PositionIdx      int    `json:"positionIdx"`
	ReduceOnly       bool   `json:"reduceOnly"`
	TriggerPrice     string `json:"triggerPrice,omitempty"`
	TriggerDirection int    `json:"triggerDirection,omitempty"` // 1 when the price rises to it, 2 when it falls
	TriggerBy        string `json:"triggerBy,omitempty"`
	stopsBody
}

// stopsBody are the stops of a whole position. An empty one is left as it is,
// "0" removes it.
type stopsBody struct {
	TakeProfit  string `json:"takeProfit,omitempty"`
	StopLoss    string `json:"stopLoss,omitempty"`
	TpslMode    string `json:"tpslMode,omitempty"`
	TpTriggerBy string `json:"tpTriggerBy,omitempty"`
	SlTriggerBy string `json:"slTriggerBy,omitempty"`
}

func stops(sl, tp *connector.Decimal) stopsBody {
	var b stopsBody
	if sl != nil {
		b.StopLoss, b.SlTriggerBy, b.TpslMode = sl.String(), "LastPrice", "Full"
	}
	if tp != nil {
		b.TakeProfit, b.TpTriggerBy, b.TpslMode = tp.String(), "LastPrice", "Full"
	}
	return b
}

// Place implements connector.Connector.
func (c *Connector) Place(ctx context.Context, r connector.OrderRequest) connector.Outcome {
	b := createBody{Symbol: r.Symbol, Side: bybitSide(r.Side), Qty: r.Volume.String(), OrderLinkID: r.Reference, stopsBody: stops(r.SL, r.TP)}
	no := connector.Rejected(connector.RejectOther, fmt.Sprintf("a %s order with the time in force %s is not supported", r.Kind, r.TIF))
	switch {
	case r.Kind == connector.Market && (r.TIF == connector.IOC || r.TIF == connector.GTC):
		b.OrderType, b.TimeInForce = "Market", "IOC"
	case r.Kind != connector.Market && r.Price == nil:
		return connector.Rejected(connector.InvalidPrice, "the order has no price")
	case r.Kind == connector.Limit:
		b.OrderType, b.Price = "Limit", r.Price.String()
		b.TimeInForce = map[connector.TimeInForce]string{connector.GTC: "GTC", connector.IOC: "IOC", connector.FOK: "FOK"}[r.TIF]
		if b.TimeInForce == "" {
			return no
		}
	case r.Kind == connector.Stop && r.TIF == connector.GTC:
		b.OrderType, b.TimeInForce = "Market", "IOC"
		b.TriggerPrice, b.TriggerBy, b.TriggerDirection = r.Price.String(), "LastPrice", 1
		if r.Side == connector.Sell {
			b.TriggerDirection = 2
		}
	default:
		return no
	}
	return c.send(ctx, b)
}

// Close implements connector.Connector. The order can only reduce.
func (c *Connector) Close(ctx context.Context, r connector.CloseRequest) connector.Outcome {
	b := createBody{Symbol: r.Symbol, Side: "Sell", OrderType: "Market", TimeInForce: "IOC", Qty: r.Volume.String(), OrderLinkID: r.Reference, ReduceOnly: true}
	if r.Side == connector.Sell {
		b.Side = "Buy"
	}
	c.mu.Lock()
	hedged := c.hedged[r.Symbol]
	c.mu.Unlock()
	if hedged { // not supported, but what is open can always be closed
		b.PositionIdx = 1
		if r.Side == connector.Sell {
			b.PositionIdx = 2
		}
	}
	return c.send(ctx, b)
}

// send sends an order once and then reads what became of it. Bybit's answer
// says only that it received the order.
func (c *Connector) send(ctx context.Context, b createBody) connector.Outcome {
	api, err := c.connected()
	if err != nil {
		return notSent(err)
	}
	b.Category = "linear"
	ctx = urgent(ctx)
	sent := api.now()
	if err := api.post(ctx, pathCreate, b, nil); err != nil {
		return failed(err)
	}
	return watch(ctx, api, b, sent)
}

// notSent is the outcome of a request that never left.
func notSent(err error) connector.Outcome {
	return connector.Rejected(connector.RejectOther, "not sent: "+err.Error())
}

// failed is the outcome of a request that was not answered with "received".
func failed(err error) connector.Outcome {
	no := refusal(err)
	if no == nil {
		return connector.Uncertain(err.Error())
	}
	code := connector.RejectOther
	switch no.code {
	case 110004, 110006, 110007, 110012, 110044, 110045, 110052:
		code = connector.NoMoney
	case 110003, 110092, 110093:
		code = connector.InvalidPrice
	case 110017, 110094:
		code = connector.InvalidVolume
	case 110009, 110020, 110021, 110090:
		code = connector.LimitReached
	case 10005, 10024, 10027:
		code = connector.TradingDisabled
	}
	return connector.Rejected(code, no.Error())
}

// settleTime is how long watch waits for the end of an order. On a demo account
// the executions showed about five seconds after the order. Not longer: the
// platform reads and sends nothing else for the account in this time.
const settleTime = 6 * time.Second

// settleDemo is the same on a demo account for an order that ended and whose
// executions are still missing: they came later than settleTime there. nile-risk
// waits 10 seconds for the answer to a close, so this stays below that.
const settleDemo = 8 * time.Second

// watch waits for the end of an order that Bybit received: the stream tells of a
// fill at once, and the lists are read at the same time as if there was none.
func watch(ctx context.Context, api *client, b createBody, sent time.Time) connector.Outcome {
	news, done := api.fills.await(b.OrderLinkID)
	defer done()
	ctx, cancel := context.WithCancel(ctx)
	polled := make(chan connector.Outcome, 1)
	go func() { polled <- poll(ctx, api, b, sent) }()
	for {
		// Before the first wait too: the stream can be faster than the answer
		// to the order.
		if o, ok := api.fills.outcome(b.OrderLinkID, b.Symbol); ok {
			cancel()
			<-polled // no request is left behind
			return o
		}
		select {
		case o := <-polled:
			cancel()
			if heard, ok := api.fills.outcome(b.OrderLinkID, b.Symbol); ok && o.Status() == "uncertain" {
				return heard // it came while the lists gave up
			}
			return o
		case <-news:
		}
	}
}

// poll reads an order that Bybit received until it is final, for settleTime or
// settleDemo at most. It reports what Bybit says, or that it does not know.
func poll(ctx context.Context, api *client, b createBody, sent time.Time) connector.Outcome {
	began := time.Now()
	limit := func(wait time.Duration) time.Time {
		until := began.Add(wait)
		if d, ok := ctx.Deadline(); ok && d.Add(-500*time.Millisecond).Before(until) {
			until = d.Add(-500 * time.Millisecond)
		}
		return until
	}
	until := limit(settleTime)
	pending := b.TriggerPrice != "" || b.TimeInForce == "GTC"
	what := "Bybit received the order; it does not show yet"
	for pause := 50 * time.Millisecond; ; pause = min(2*pause, 500*time.Millisecond) {
		var l struct{ List []order }
		if err := api.get(ctx, pathOpen, url.Values{"category": {"linear"}, "orderLinkId": {b.OrderLinkID}}, &l); err != nil {
			return connector.Uncertain("Bybit received the order; reading it failed: " + err.Error())
		}
		if len(l.List) == 1 && l.List[0].OrderLinkID == b.OrderLinkID {
			o := l.List[0]
			what = "Bybit received the order; its state is " + o.OrderStatus
			state, known := states[o.OrderStatus]
			switch {
			case !known || !o.CumExecQty.set:
				return connector.Uncertain(what)
			case state == connector.StateWorking && pending:
				return connector.Uncertain(what)
			case state == connector.StateWorking:
			case o.CumExecQty.IsZero() && state != connector.StateFilled:
				return connector.Rejected(connector.RejectOther, fmt.Sprintf("Bybit ended the order without a fill (%s, %s)", o.OrderStatus, o.RejectReason))
			default:
				fills, err := readFills(ctx, api, b.OrderLinkID, sent.Add(-time.Hour), api.now().Add(time.Minute))
				if err != nil {
					return connector.Uncertain("the order ended; reading its fills failed: " + err.Error())
				}
				if x, err := executionsOf(fills, o.OrderID, o.CumExecQty.Rat()); err == nil && sum(x).Cmp(o.CumExecQty.Rat()) == 0 {
					if state == connector.StateFilled {
						return connector.Filled(o.OrderID, x, b.Symbol)
					}
					return connector.PartiallyFilled(o.OrderID, x, b.Symbol)
				}
				what = "the order ended; its fills do not show yet"
				if api.base == demo {
					until = limit(settleDemo)
				}
			}
		}
		if time.Until(until) < pause {
			return connector.Uncertain(what)
		}
		select {
		case <-ctx.Done():
			return connector.Uncertain(what)
		case <-time.After(pause):
		}
	}
}

func fillsOf(ref string, from, to time.Time) url.Values {
	return url.Values{"category": {"linear"}, "orderLinkId": {ref}, "startTime": {ms(from)}, "endTime": {ms(to)}, "limit": {"100"}}
}

func readFills(ctx context.Context, api *client, ref string, from, to time.Time) ([]fill, error) {
	some, err := pages[fill](ctx, api, pathFills, fillsOf(ref, from, to))
	if err != nil {
		return nil, err
	}
	return api.fills.merge(ref, some, from, to), nil
}

// fillMemory keeps the executions that Bybit told of in the last hour, in a list
// or by the stream. An execution never changes, but Bybit can leave one out of a
// list, for seconds after the trade and also after it was in an earlier one; the
// order then looked unfinished.
type fillMemory struct {
	mu    sync.Mutex
	seen  map[string][]fill        // by reference
	over  map[string]ended         // orders that ended, by reference; only from the stream
	waits map[string]chan struct{} // who waits for news from the stream, by reference
	// otherwise: the stream named an execution otherwise than the list. Then
	// orders are confirmed from the lists only.
	otherwise bool
}

const fillsFor = time.Hour

func sameFill(f fill) func(fill) bool {
	return func(x fill) bool { return x.ExecID == f.ExecID && x.OrderID == f.OrderID }
}

// merge adds to a list what was known before for the same reference and time.
func (m *fillMemory) merge(ref string, some []fill, from, to time.Time) []fill {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := slices.Clone(some)
	for _, f := range m.seen[ref] {
		if !(f.heard && m.otherwise) && !slices.ContainsFunc(some, sameFill(f)) && !f.ExecTime.Before(from) && !f.ExecTime.After(to) {
			out = append(out, f)
		}
	}
	old := to.Add(-fillsFor)
	for _, f := range some {
		m.keep(ref, f, old)
	}
	if !m.otherwise && namedOtherwise(out) {
		m.otherwise = true
		log.Print("Bybit's live stream names executions otherwise than its list: orders are confirmed from the lists")
	}
	m.forget(old)
	return out
}

// namedOtherwise says that an order has more executions than its volume, with
// those that only the stream told of. The volume is the largest that one of them
// names: an order can be changed while it waits.
func namedOtherwise(fills []fill) bool {
	for _, h := range fills {
		if !h.heard {
			continue
		}
		volume := h.OrderQty
		for _, f := range fills {
			if f.OrderID == h.OrderID && f.OrderQty.set && f.OrderQty.Cmp(volume.Decimal) > 0 {
				volume = f.OrderQty
			}
		}
		if xs, err := executions(fills, h.OrderID); err == nil && sum(xs).Cmp(volume.Rat()) > 0 {
			return true
		}
	}
	return false
}

// forget drops what is older. The caller holds m.mu.
func (m *fillMemory) forget(old time.Time) {
	maps.DeleteFunc(m.seen, func(_ string, list []fill) bool {
		return !slices.ContainsFunc(list, func(f fill) bool { return f.ExecTime.After(old) })
	})
	maps.DeleteFunc(m.over, func(_ string, e ended) bool { return !e.at.After(old) })
}

// keep remembers an execution. The caller holds m.mu.
func (m *fillMemory) keep(ref string, f fill, old time.Time) {
	if f.OrderLinkID != ref || f.ExecID == "" || !f.ExecTime.After(old) {
		return
	}
	if i := slices.IndexFunc(m.seen[ref], sameFill(f)); i >= 0 {
		if !f.heard {
			m.seen[ref][i] = f // the list is what counts
		}
		return
	}
	if m.seen == nil {
		m.seen = map[string][]fill{}
	}
	m.seen[ref] = append(m.seen[ref], f)
}

// executions are the fills of one order.
func executions(fills []fill, orderID string) ([]connector.Execution, error) {
	var out []connector.Execution
	seen := map[string]bool{}
	for _, f := range fills {
		if f.OrderID != orderID || seen[f.ExecID] {
			continue
		}
		if f.ExecID == "" || !f.ExecQty.set || !f.ExecPrice.set || f.ExecTime.IsZero() {
			return nil, errors.New("Bybit gave an incomplete execution")
		}
		seen[f.ExecID] = true
		out = append(out, connector.Execution{ID: f.ExecID, Volume: f.ExecQty.Decimal, Price: f.ExecPrice.Decimal, Time: f.ExecTime.Time})
	}
	return out, nil
}

func sum(xs []connector.Execution) *big.Rat {
	total := new(big.Rat)
	for _, x := range xs {
		total.Add(total, x.Volume.Rat())
	}
	return total
}

// farthest is how far Find looks back.
const farthest = 30 * 24 * time.Hour

// Find implements connector.Connector. It asks Bybit for everything with this
// reference: executions, open and just finished orders, and the history of
// finished and of cancelled orders. Any part that fails is an error.
func (c *Connector) Find(ctx context.Context, ref string, since time.Time) (connector.Found, error) {
	api, err := c.connected()
	if err != nil {
		return connector.Found{}, err
	}
	reach := farthest
	if api.base == demo {
		reach = week // a demo account forgets its orders then
	}
	now := api.now()
	if oldest := now.Add(-reach); since.Before(oldest.Add(-time.Second)) {
		since = oldest
	}
	began := time.Now()
	wait := patience
	if over := api.fills.end(ref); over != nil && len(windows(since, now.Add(time.Minute))) == 1 {
		f, ok, err := findEnded(ctx, api, ref, since)
		if ok || err != nil {
			return f, err
		}
		// Only soon after: a later search must not hold up a close for so long.
		wait = max(wait, patienceEnded-now.Sub(over.at))
	}
	for look := 1; ; look++ {
		f, err := find(ctx, api, ref, since)
		if !errors.Is(err, errMoving) || look >= 3 && time.Since(began) > wait {
			return f, err
		}
		select {
		case <-ctx.Done():
			return connector.Found{}, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
}

// patience is how long Find looks again while Bybit's lists do not agree. It is
// short on purpose: the platform holds back other orders of the account, also a
// close, while it waits for Find, and asks again by itself.
const patience = 1500 * time.Millisecond

// patienceEnded is the same when the stream said that the order is over: it was
// confirmed at once then, and the lists are behind.
const patienceEnded = 4 * time.Second

var errMoving = errors.New("Bybit's orders and executions do not agree yet")

// window is a part of the history that one request can ask for.
type window struct{ from, to time.Time }

func windows(from, to time.Time) (out []window) {
	for ; from.Before(to); from = from.Add(week) {
		w := window{from, from.Add(week)}
		if w.to.After(to) {
			w.to = to
		}
		out = append(out, w)
	}
	return out
}

// findEnded is find for an order that is over, as the stream said. Such an order
// moves from one list to another no more, so all of them are asked at the same
// time, and only for their first page. The answer counts only when they show one
// order, ended and with all of its executions, so that no other page could add
// one; otherwise Find goes the long way. The error is a rate limit, which ends Find.
func findEnded(ctx context.Context, api *client, ref string, since time.Time) (connector.Found, bool, error) {
	s := search{ref: ref, now: api.now(), byID: map[string]order{}, over: api.fills.end(ref)}
	end := s.now.Add(time.Minute)
	orders := func(path string, more url.Values) *answer[[]order] {
		q := url.Values{"category": {"linear"}, "orderLinkId": {ref}, "limit": {"50"}}
		maps.Copy(q, more)
		return ask(nil, func() ([]order, error) { return firstPage[order](ctx, api, path, q) })
	}
	fills := ask(nil, func() ([]fill, error) {
		some, err := firstPage[fill](ctx, api, pathFills, fillsOf(ref, since, end))
		return api.fills.merge(ref, some, since, end), err
	})
	lists := []*answer[[]order]{
		orders(pathOpen, nil),
		orders(pathHistory, url.Values{"startTime": {ms(since)}, "endTime": {ms(end)}}),
		orders(pathHistory, url.Values{"startTime": {ms(since)}, "endTime": {ms(end)}, "orderStatus": {"Cancelled,Rejected,Deactivated"}}),
	}
	var err error
	s.fills, err = fills.wait(ctx)
	for _, l := range lists {
		some, bad := l.wait(ctx)
		if bad == nil {
			bad = s.add(some)
		}
		err = errors.Join(err, bad)
	}
	var limit *connector.RateLimitedError
	if errors.As(err, &limit) {
		return connector.Found{}, false, err
	}
	if err != nil || len(s.ids) != 1 || states[s.byID[s.ids[0]].OrderStatus] == connector.StateWorking {
		return connector.Found{}, false, nil
	}
	f, err := s.result(since)
	return f, err == nil && len(f.Orders) == 1, nil
}

func find(ctx context.Context, api *client, ref string, since time.Time) (connector.Found, error) {
	s := search{ref: ref, now: api.now(), byID: map[string]order{}, over: api.fills.end(ref)}
	fills := func(from, to time.Time) error {
		for _, w := range windows(from, to) {
			some, err := readFills(ctx, api, ref, w.from, w.to)
			if err != nil {
				return err
			}
			s.fills = append(s.fills, some...)
		}
		return nil
	}
	orders := func(path string, q url.Values) *answer[[]order] {
		q.Set("category", "linear")
		q.Set("orderLinkId", ref)
		q.Set("limit", "50")
		return ask(nil, func() ([]order, error) { return pages[order](ctx, api, path, q) })
	}
	add := func(lists ...*answer[[]order]) error {
		var all error
		for _, l := range lists { // each is waited for: no request is left behind
			<-l.done
			if all == nil && l.err != nil {
				all = l.err
			}
			if all == nil {
				all = s.add(l.value)
			}
		}
		return all
	}
	end := s.now.Add(time.Minute)
	// The history comes after the open orders: an order that ends in between is
	// then in one of the two, never in neither. The executions may be older or
	// newer than either: they then do not agree, and Find looks again.
	open := orders(pathOpen, url.Values{})
	err := fills(since, end)
	if bad := add(open); err == nil {
		err = bad
	}
	if err != nil {
		return connector.Found{}, err
	}
	for _, w := range windows(since, end) {
		from, to := []string{ms(w.from)}, []string{ms(w.to)}
		if err := add(
			orders(pathHistory, url.Values{"startTime": from, "endTime": to}),
			// Without this Bybit leaves out what was cancelled or rejected.
			orders(pathHistory, url.Values{"startTime": from, "endTime": to, "orderStatus": {"Cancelled,Rejected,Deactivated"}}),
		); err != nil {
			return connector.Found{}, err
		}
	}
	f, err := s.result(since)
	// An order can have filled in part before the search begins.
	for from := since; errors.Is(err, errEarlier) && s.now.Sub(from) < 13*week; {
		older := from.Add(-week)
		if err := fills(older, from.Add(-time.Millisecond)); err != nil {
			return connector.Found{}, err
		}
		from = older
		f, err = s.result(since)
	}
	return f, err
}

var errEarlier = errors.New("Bybit does not show all executions of the order")

// search is what Bybit said about one reference.
type search struct {
	ref   string
	now   time.Time
	fills []fill
	byID  map[string]order
	ids   []string
	// over is the end of an order that the stream told of. It is never an
	// answer, only a reason to look again while the lists are behind it.
	over *ended
}

func (s *search) add(orders []order) error {
	for _, o := range orders {
		if _, known := states[o.OrderStatus]; !known || o.OrderLinkID != s.ref || o.OrderID == "" || !o.CumExecQty.set {
			return fmt.Errorf("Bybit gave an order that this connector cannot read (state %q)", o.OrderStatus)
		}
		old, seen := s.byID[o.OrderID]
		if !seen {
			s.ids = append(s.ids, o.OrderID)
		}
		if !seen || states[old.OrderStatus] == connector.StateWorking {
			s.byID[o.OrderID] = o // an end is final
		}
	}
	return nil
}

func (s *search) result(since time.Time) (connector.Found, error) {
	f := connector.Found{CoveredFrom: since}
	ids := slices.Clone(s.ids)
	for _, x := range s.fills {
		if x.OrderLinkID != s.ref {
			return connector.Found{}, errors.New("Bybit gave an execution of another order")
		}
		if !slices.Contains(ids, x.OrderID) {
			ids = append(ids, x.OrderID)
		}
	}
	for _, id := range ids {
		o, ok := s.byID[id]
		xs, err := executions(s.fills, id)
		if ok {
			xs, err = executionsOf(s.fills, id, o.CumExecQty.Rat())
		}
		if err != nil {
			return connector.Found{}, err
		}
		r := connector.FoundOrder{ID: id, Reference: s.ref, Executions: xs}
		if ok {
			r.State, r.Message = states[o.OrderStatus], o.RejectReason
			if s.over != nil && s.over.OrderID == id && (r.State == connector.StateWorking || o.CumExecQty.Cmp(s.over.CumExecQty.Decimal) < 0) {
				return connector.Found{}, errMoving
			}
			switch d := sum(xs).Cmp(o.CumExecQty.Rat()); {
			case d < 0 && o.CreatedTime.Before(since):
				return connector.Found{}, errEarlier
			case d != 0:
				return connector.Found{}, errMoving
			}
		} else if r.State, err = s.forgotten(id, xs); err != nil {
			return connector.Found{}, err
		}
		for _, x := range s.fills {
			if x.OrderID == id && !slices.Contains(r.PositionIDs, x.Symbol) {
				r.PositionIDs = append(r.PositionIDs, x.Symbol)
			}
		}
		f.Orders = append(f.Orders, r)
	}
	return f, nil
}

// forgotten is the state of an order of which only executions are left. An open
// order would have been listed, so this one ended; Bybit forgets a cancelled
// order after a day. The executions tell what the order was for and what was
// still open after each of them.
func (s *search) forgotten(id string, xs []connector.Execution) (connector.OrderState, error) {
	var volume, open num
	for _, x := range s.fills {
		if x.OrderID != id {
			continue
		}
		if !x.OrderQty.set || !x.LeavesQty.set {
			return "", errors.New("Bybit gave an execution without the volume of its order")
		}
		if !open.set || x.LeavesQty.Cmp(open.Decimal) < 0 {
			open = x.LeavesQty
		}
		volume = x.OrderQty
	}
	if !slices.ContainsFunc(s.fills, func(f fill) bool { return f.OrderID == id && !f.heard }) {
		return "", errMoving // only the stream told of it so far
	}
	filled := sum(xs)
	if filled.Cmp(volume.Rat()) == 0 {
		return connector.StateFilled, nil
	}
	if filled.Add(filled, open.Rat()).Cmp(volume.Rat()) != 0 {
		return "", errEarlier
	}
	for _, x := range xs {
		if s.now.Sub(x.Time) < 10*time.Minute {
			return "", errMoving // Bybit is late with the order, not done with it
		}
	}
	return connector.StateCancelled, nil
}

// target finds the order of a change: the last book, or Bybit.
func (c *Connector) target(ctx context.Context, api *client, id string) (target, error) {
	c.mu.Lock()
	t, ok := c.pending[id]
	c.mu.Unlock()
	if ok {
		return t, nil
	}
	var l struct{ List []order }
	if err := api.get(ctx, pathOpen, url.Values{"category": {"linear"}, "orderId": {id}}, &l); err != nil {
		return target{}, err
	}
	for _, o := range l.List {
		if o.OrderID == id {
			return target{o.Symbol, o.OrderStatus == "Untriggered"}, nil
		}
	}
	return target{}, errors.New("Bybit has no open order with this id")
}

// change sends a change once. The platform confirms it by reading.
func change(ctx context.Context, api *client, path string, body any) connector.Outcome {
	err := api.post(ctx, path, body, nil)
	switch {
	case err == nil:
		return connector.Uncertain("Bybit received the change; confirm it by reading")
	case notChanged(err):
		return connector.Uncertain("nothing to change: Bybit has these values already")
	}
	return failed(err)
}

// Cancel implements connector.Connector.
func (c *Connector) Cancel(ctx context.Context, r connector.CancelRequest) connector.Outcome {
	api, err := c.connected()
	if err != nil {
		return notSent(err)
	}
	ctx = urgent(ctx)
	t, err := c.target(ctx, api, r.OrderID)
	if err != nil {
		return notSent(err)
	}
	return change(ctx, api, pathCancel, map[string]string{"category": "linear", "symbol": t.symbol, "orderId": r.OrderID})
}

// Modify implements connector.Modifier.
func (c *Connector) Modify(ctx context.Context, r connector.ModifyRequest) connector.Outcome {
	api, err := c.connected()
	if err != nil {
		return notSent(err)
	}
	ctx = urgent(ctx)
	sl, tp := r.SL, r.TP
	if r.ClearSL {
		sl = &connector.Decimal{}
	}
	if r.ClearTP {
		tp = &connector.Decimal{}
	}
	if r.TargetKind == connector.TargetPosition {
		return c.moveStops(ctx, api, r.TargetID, sl, tp)
	}
	t, err := c.target(ctx, api, r.TargetID)
	if err != nil {
		return notSent(err)
	}
	b := struct {
		Category     string `json:"category"`
		Symbol       string `json:"symbol"`
		OrderID      string `json:"orderId"`
		Price        string `json:"price,omitempty"`
		TriggerPrice string `json:"triggerPrice,omitempty"`
		stopsBody
	}{Category: "linear", Symbol: t.symbol, OrderID: r.TargetID, stopsBody: stops(sl, tp)}
	switch {
	case r.StopPrice != nil:
		return connector.Rejected(connector.RejectOther, "stop-limit orders are not supported")
	case r.Price != nil && t.conditional:
		b.TriggerPrice = r.Price.String()
	case r.Price != nil:
		b.Price = r.Price.String()
	}
	return change(ctx, api, pathAmend, b)
}

// moveStops sets the stops of a whole position. It always sends both: Bybit does
// not document what becomes of one that is left out.
func (c *Connector) moveStops(ctx context.Context, api *client, id string, sl, tp *connector.Decimal) connector.Outcome {
	symbol := strings.TrimSuffix(id, shortLeg)
	list, err := c.positions(ctx, api, url.Values{"symbol": {symbol}})
	if err != nil {
		return notSent(err)
	}
	list = slices.DeleteFunc(list, func(p position) bool { return p.id() != id || p.Size.IsZero() })
	if len(list) != 1 {
		return notSent(fmt.Errorf("Bybit has %d positions %s", len(list), id))
	}
	p := list[0]
	if sl == nil {
		sl = p.StopLoss.price()
	}
	if tp == nil {
		tp = p.TakeProfit.price()
	}
	b := struct {
		Category    string `json:"category"`
		Symbol      string `json:"symbol"`
		PositionIdx int    `json:"positionIdx"`
		stopsBody
	}{"linear", symbol, p.PositionIdx, stops(sl, tp)}
	return change(ctx, api, pathStops, b)
}
