package venue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connectors/testkit"
)

func connect(t *testing.T, r *testkit.Rig, base string) connector.Session {
	t.Helper()
	r.Env.Params = connector.NewParams(map[string]string{"api_url": base})
	s, err := r.Connector.Connect(t.Context(), r.Env)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func ref(n int) string { return fmt.Sprintf("nile-venue%d", n) }

func buy(n int) connector.OrderRequest {
	return connector.OrderRequest{Reference: ref(n), Symbol: "BTCUSDT", Side: connector.Buy, Kind: connector.Market, TIF: connector.IOC, Volume: connector.MustDecimal("0.01")}
}

func TestRights(t *testing.T) {
	for name, c := range map[string]struct {
		more map[string][]string
		want connector.CloseOnlyReason
	}{
		"contract only": {nil, ""},
		"spot too":      {map[string][]string{"Spot": {"SpotTrade"}}, ""},
		"transfers":     {map[string][]string{"Wallet": {"AccountTransfer"}}, connector.KeyCanWithdraw},
		"earn":          {map[string][]string{"Earn": {"Earn"}}, connector.KeyCanWithdraw},
		"a new one":     {map[string][]string{"SomethingNew": {"X"}}, connector.KeyCanWithdraw},
	} {
		t.Run(name, func(t *testing.T) {
			r, f := build(t)
			f.wallet = c.more
			s := connect(t, r, live)
			if s.State != connector.Connected || s.CloseOnly != c.want {
				t.Fatalf("%+v", s)
			}
			for group := range c.more {
				if c.want != "" && !strings.Contains(s.Detail, group) {
					t.Errorf("the text does not name %s: %s", group, s.Detail)
				}
			}
		})
	}
}

func TestReadOnlyKey(t *testing.T) {
	r, _ := build(t)
	r.Broker.SetKey(testkit.Key{ReadOnly: true})
	connect(t, r, live)
	if a, err := r.Connector.Account(t.Context()); err != nil || a.TradingAllowed {
		t.Fatalf("%+v, %v", a, err)
	}
}

func TestPortfolioMargin(t *testing.T) {
	r, f := build(t)
	f.margin = "PORTFOLIO_MARGIN"
	if s := connect(t, r, live); s.CloseOnly != connector.AccountMode {
		t.Fatalf("%+v", s)
	}
}

func TestAnotherAccountsKey(t *testing.T) {
	r, _ := build(t)
	r.Env.Credentials = connector.NewCredentials(map[string]string{"uid": "99999999", "api_key": testKey, "api_secret": testSecret})
	s := connect(t, r, live)
	if s.State != connector.Locked || s.Reason != connector.LoginRefused || strings.Contains(s.Detail, "99999999") {
		t.Fatalf("%+v", s)
	}
	if _, err := r.Connector.Positions(t.Context()); err == nil {
		t.Error("a locked session still reads")
	}
	if o := r.Connector.Place(t.Context(), buy(1)); o.Status() != "rejected" || r.Server.Count(http.MethodPost, "/") != 0 {
		t.Errorf("a locked session placed an order: %s %s", o.Status(), o.Text())
	}
}

// A demo account that cannot be asked about its key works; a real one does not.
func TestKeyInfoNotSupported(t *testing.T) {
	r, f := build(t)
	f.noKeyInfo = true
	if s := connect(t, r, demo); s.State != connector.Connected || s.CloseOnly != "" {
		t.Fatalf("%+v", s)
	}
	a, err := r.Connector.Account(t.Context())
	if err != nil || a.TradeMode != connector.Demo || a.Login != testUID || a.Server != "api-demo.bybit.com" || !a.TradingAllowed {
		t.Fatalf("%+v, %v", a, err)
	}
	r.Env.Params = connector.NewParams(map[string]string{"api_url": live})
	if s, err := r.Connector.Connect(t.Context(), r.Env); err == nil {
		t.Fatalf("a real account without the rights of its key: %+v", s)
	}
}

func TestOtherAddress(t *testing.T) {
	r, _ := build(t)
	for _, u := range []string{"", "https://api.bybit.com.example", "http://api.bybit.com", "https://api.bybit.com/"} {
		r.Env.Params = connector.NewParams(map[string]string{"api_url": u})
		if _, err := r.Connector.Connect(t.Context(), r.Env); err == nil {
			t.Errorf("%q was accepted", u)
		}
	}
	if n := len(r.Server.Requests()); n != 0 {
		t.Errorf("%d requests", n)
	}
}

// Session looks again after a while, and a failure changes nothing.
func TestSessionLooksAgain(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	c := r.Connector.(*Connector)
	old := func() { c.mu.Lock(); c.checked = time.Now().Add(-time.Hour); c.mu.Unlock() }
	r.Broker.SetKey(testkit.Key{Withdraw: true})
	if s, _ := c.Session(t.Context()); s.CloseOnly != "" {
		t.Fatalf("it asked at once: %+v", s)
	}
	old()
	r.Server.Inject(testkit.Fault{Before: testkit.Drop, Times: -1})
	if s, err := c.Session(t.Context()); err != nil || s.State != connector.Connected || s.CloseOnly != "" {
		t.Fatalf("%+v, %v", s, err)
	}
	r.Server.Heal()
	old()
	if s, _ := c.Session(t.Context()); s.CloseOnly != connector.KeyCanWithdraw {
		t.Fatalf("%+v", s)
	}
}

// The platform's risk evidence needs the profit and the swap of a position, and
// tells an old position from a new one by its opening time.
func TestPosition(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	var opened []time.Time
	for n := range 2 {
		if o := r.Connector.Place(t.Context(), buy(n)); o.Status() != "filled" {
			t.Fatalf("%s %s", o.Status(), o.Text())
		}
		ps, err := r.Connector.Positions(t.Context())
		if err != nil || len(ps) != 1 || ps[0].Profit == nil || ps[0].Swap == nil {
			t.Fatalf("%+v, %v", ps, err)
		}
		opened = append(opened, ps[0].OpenedAt)
		q := connector.CloseRequest{Reference: ref(n + 10), Symbol: "BTCUSDT", Side: connector.Buy, Volume: ps[0].Volume}
		if o := r.Connector.Close(t.Context(), q); o.Status() != "filled" {
			t.Fatalf("%s %s", o.Status(), o.Text())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !opened[1].After(opened[0]) {
		t.Errorf("the second position has the opening time of the first: %v", opened)
	}
}

// The cursor of a finished read gives new deals only, also those of the same
// millisecond.
func TestDealsCursor(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	since := time.Now().Add(-time.Hour)
	seen := map[string]bool{}
	cursor := ""
	for n := range 60 {
		if _, err := r.Broker.Submit(testkit.Order{Reference: ref(n), Symbol: "BTCUSDT", Side: connector.Buy, Kind: connector.Market, Volume: connector.MustDecimal("0.001")}); err != nil {
			t.Fatal(err)
		}
		if n%4 == 3 {
			continue
		}
		p, err := r.Connector.Deals(t.Context(), since, cursor)
		if err != nil || p.HasMore || p.HistoryFrom.IsZero() || len(p.NextCursor) > 256 {
			t.Fatalf("%+v, %v", p, err)
		}
		for _, d := range p.Deals {
			if seen[d.ID] {
				t.Errorf("the deal %s came again", d.ID)
			}
			seen[d.ID] = true
		}
		cursor = p.NextCursor
	}
	if len(seen) != 59 {
		t.Errorf("%d deals", len(seen))
	}
	if _, err := r.Connector.Deals(t.Context(), since, "x"); err == nil {
		t.Error("a foreign cursor was accepted")
	}
}

// A window with more lines than one read takes is cut, and nothing is lost.
func TestManyDeals(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	const n = 1300
	for i := range n {
		if _, err := r.Broker.Submit(testkit.Order{Symbol: "BTCUSDT", Side: []connector.Side{connector.Buy, connector.Sell}[i%2], Kind: connector.Market, Volume: connector.MustDecimal("0.001")}); err != nil {
			t.Fatal(err)
		}
		if i%50 == 49 {
			r.Broker.Age(9 * time.Hour) // ten days in all: over two windows
		}
	}
	seen := map[string]bool{}
	var last time.Time
	cursor, more := "", true
	for more {
		p, err := r.Connector.Deals(t.Context(), time.Now().Add(-20*24*time.Hour), cursor)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range p.Deals {
			if seen[d.ID] || d.Time.Before(last) {
				t.Fatalf("the deal %s came twice or late", d.ID)
			}
			seen[d.ID], last = true, d.Time
		}
		cursor, more = p.NextCursor, p.HasMore
	}
	if len(seen) != n {
		t.Errorf("%d deals of %d", len(seen), n)
	}
	if asked := r.Server.Count(http.MethodGet, "/v5/account/transaction-log"); asked > 100 {
		t.Errorf("%d requests for %d deals", asked, n)
	}
}

func TestDealEntry(t *testing.T) {
	for _, c := range []struct {
		side, qty, after string
		want             connector.DealEntry
	}{
		{"Buy", "1", "1", connector.EntryIn}, {"Buy", "1", "3", connector.EntryIn}, {"Buy", "1", "0", connector.EntryOut}, {"Buy", "1", "-2", connector.EntryOut}, {"Buy", "3", "1", connector.EntryInOut},
		{"Sell", "1", "-1", connector.EntryIn}, {"Sell", "1", "-3", connector.EntryIn}, {"Sell", "1", "0", connector.EntryOut}, {"Sell", "1", "2", connector.EntryOut}, {"Sell", "3", "-1", connector.EntryInOut},
	} {
		var e entry
		line := fmt.Sprintf(`{"side":%q,"qty":%q,"size":%q,"tradeId":"x","tradePrice":"1","fee":"0.1","cashFlow":"0","transactionTime":"1700000000000"}`, c.side, c.qty, c.after)
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatal(err)
		}
		if d, err := deal(e); err != nil || d.Entry != c.want {
			t.Errorf("%+v: %s, %v", c, d.Entry, err)
		}
	}
}

// Demo accounts forget after a week, and Find says so.
func TestFindReach(t *testing.T) {
	r, _ := build(t)
	for base, reach := range map[string]time.Duration{demo: week, live: farthest} {
		connect(t, r, base)
		f, err := r.Connector.Find(t.Context(), ref(1), time.Now().Add(-365*24*time.Hour))
		if got := time.Since(f.CoveredFrom); err != nil || (got-reach).Abs() > time.Minute {
			t.Errorf("%s: covered %s, %v", base, got, err)
		}
		since := time.Now().Add(-week)
		if f, err := r.Connector.Find(t.Context(), ref(1), since); err != nil || f.CoveredFrom.After(since) {
			t.Errorf("%s: a week is covered from %s, want %s: %v", base, f.CoveredFrom, since, err)
		}
	}
}

// A few executions of an order that Bybit does not list yet are not its end.
func TestLateOrder(t *testing.T) {
	now := time.Now()
	n := func(s string) num { return num{connector.MustDecimal(s), true} }
	look := func(at time.Time, orders []order, volume, leaves string) (connector.OrderState, error) {
		s := search{ref: ref(1), now: at, byID: map[string]order{}, fills: []fill{{OrderID: "o", OrderLinkID: ref(1), Symbol: "BTCUSDT", ExecID: "x", ExecQty: n("1"), ExecPrice: n("1"), OrderQty: n(volume), LeavesQty: n(leaves), ExecTime: millis{now}}}}
		if err := s.add(orders); err != nil {
			return "", err
		}
		f, err := s.result(now)
		if err != nil {
			return "", err
		}
		return f.Orders[0].State, nil
	}
	if s, err := look(now, nil, "2", "1"); err == nil {
		t.Errorf("%s, want an error", s)
	}
	if s, err := look(now.Add(time.Hour), nil, "2", "1"); err != nil || s != connector.StateCancelled {
		t.Errorf("%s, %v", s, err)
	}
	if s, err := look(now.Add(time.Hour), nil, "3", "1"); err == nil {
		t.Errorf("%s though an execution is missing", s)
	}
	if s, err := look(now, nil, "1", "0"); err != nil || s != connector.StateFilled {
		t.Errorf("%s, %v", s, err)
	}
	if s, err := look(now, []order{{OrderID: "o", OrderLinkID: ref(1), OrderStatus: "Filled", CumExecQty: n("2"), CreatedTime: millis{now}}}, "2", "1"); err == nil {
		t.Errorf("an order with half its executions: %s, want an error", s)
	}
}

// Only a demo account gets more than settleTime for the executions of a close.
func TestCloseOnDemoWaitsLonger(t *testing.T) {
	t.Parallel()
	for base, want := range map[string]string{demo: "filled", live: "uncertain"} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()
			r, f := build(t)
			connect(t, r, base)
			vol := connector.MustDecimal("0.01")
			if _, err := f.b.Submit(testkit.Order{Reference: ref(1), Symbol: "BTCUSDT", Side: connector.Buy, Kind: connector.Market, Volume: vol}); err != nil {
				t.Fatal(err)
			}
			f.late = settleTime + time.Second
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			o := r.Connector.Close(ctx, connector.CloseRequest{Reference: ref(2), Symbol: "BTCUSDT", Side: connector.Buy, Volume: vol})
			if string(o.Status()) != want || len(f.b.Orders()) != 2 {
				t.Errorf("%+v with %d orders, want %s", o, len(f.b.Orders()), want)
			}
		})
	}
}

// An execution that Bybit showed once stays known when a later answer lacks it.
func TestFillsStayKnown(t *testing.T) {
	now := time.Now()
	from, to := now.Add(-time.Hour), now.Add(time.Minute)
	a := fill{OrderID: "o", OrderLinkID: ref(1), ExecID: "a", ExecTime: millis{now}}
	b := fill{OrderID: "o", OrderLinkID: ref(1), ExecID: "b", ExecTime: millis{now}}
	var m fillMemory
	m.merge(ref(1), []fill{a}, from, to)
	if got := m.merge(ref(1), []fill{b}, from, to); len(got) != 2 {
		t.Errorf("%+v, want both", got)
	}
	if got := m.merge(ref(1), []fill{a, b}, from, to); len(got) != 2 {
		t.Errorf("%+v, want each once", got)
	}
	if got := m.merge(ref(2), nil, from, to); len(got) != 0 {
		t.Errorf("%+v of another order", got)
	}
	if got := m.merge(ref(1), nil, from, now.Add(-time.Minute)); len(got) != 0 {
		t.Errorf("%+v outside the time asked for", got)
	}
	if m.merge(ref(2), nil, from, now.Add(2*time.Hour)); len(m.seen) != 0 {
		t.Errorf("%+v kept after an hour", m.seen)
	}
}

// An order whose executions show seconds later is reported as filled, with them.
func TestPlaceWaitsForExecutions(t *testing.T) {
	t.Parallel()
	r, f := build(t)
	connect(t, r, demo)
	f.late = 4500 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	o := r.Connector.Place(ctx, connector.OrderRequest{Reference: ref(1), Symbol: "BTCUSDT", Side: connector.Buy, Kind: connector.Market, TIF: connector.IOC, Volume: connector.MustDecimal("0.01")})
	if o.Status() != "filled" || len(f.b.Orders()) != 1 {
		t.Errorf("%+v with %d orders", o, len(f.b.Orders()))
	}
}

// Bybit can show an order as filled a moment before its executions. Find looks
// again for a short time only, because a close can be waiting for it.
func TestFindWaitsForExecutions(t *testing.T) {
	for _, c := range []struct {
		name  string
		late  time.Duration
		found bool
	}{
		{"they come", time.Second, true},
		{"they do not come", time.Hour, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, f := build(t)
			connect(t, r, demo)
			f.late = c.late
			if _, err := f.b.Submit(testkit.Order{Reference: ref(1), Symbol: "BTCUSDT", Side: connector.Buy, Kind: connector.Market, Volume: connector.MustDecimal("0.01")}); err != nil {
				t.Fatal(err)
			}
			began := time.Now()
			got, err := r.Connector.Find(t.Context(), ref(1), began.Add(-time.Hour))
			if took := time.Since(began); took > 3*time.Second {
				t.Errorf("it took %s", took)
			}
			if !c.found {
				if !errors.Is(err, errMoving) {
					t.Errorf("%+v, %v, want %v", got, err, errMoving)
				}
				return
			}
			if err != nil || len(got.Orders) != 1 || got.Orders[0].State != connector.StateFilled || len(got.Orders[0].Executions) != 1 || len(got.Orders[0].PositionIDs) != 1 {
				t.Errorf("%+v, %v", got, err)
			}
		})
	}
}

// An order that filled in part long before the search is found with all of it,
// also when Bybit forgot the order.
func TestFindEarlierPart(t *testing.T) {
	for _, forgotten := range []bool{false, true} {
		r, f := build(t)
		connect(t, r, live)
		o := testkit.Order{Reference: ref(1), Symbol: "BTCUSDT", Side: connector.Buy, Kind: connector.Limit, Price: number("50000"), Volume: connector.MustDecimal("0.03")}
		if _, err := f.b.Submit(o); err != nil {
			t.Fatal(err)
		}
		if err := f.b.FillPart(ref(1), connector.MustDecimal("0.01")); err != nil {
			t.Fatal(err)
		}
		f.b.Age(20 * 24 * time.Hour)
		f.b.SetPrice("BTCUSDT", connector.MustDecimal("49999"), connector.MustDecimal("49999.1"))
		f.b.Age(time.Hour)
		want := connector.StateFilled
		if forgotten {
			f.b.ForgetOrders()
			want = connector.StateCancelled // the fake then says that it was for more
		}
		got, err := r.Connector.Find(t.Context(), ref(1), time.Now().Add(-5*24*time.Hour))
		if err != nil || len(got.Orders) != 1 || got.Orders[0].State != want || len(got.Orders[0].Executions) != 2 {
			t.Errorf("%+v, %v", got, err)
		}
	}
}

// After a restart Bybit lists only open orders; what ended is in the history.
func TestFindInHistory(t *testing.T) {
	r, f := build(t)
	f.noLately = true
	connect(t, r, live)
	for n, end := range []func(id string) error{f.b.Cancel, func(string) error {
		f.b.SetPrice("BTCUSDT", connector.MustDecimal("49999"), connector.MustDecimal("49999.1"))
		return nil
	}} {
		o, err := f.b.Submit(testkit.Order{Reference: ref(n), Symbol: "BTCUSDT", Side: connector.Buy, Kind: connector.Limit, Price: number("50000"), Volume: connector.MustDecimal("0.03")})
		if err != nil {
			t.Fatal(err)
		}
		if err := end(o.ID); err != nil {
			t.Fatal(err)
		}
		got, err := r.Connector.Find(t.Context(), ref(n), time.Now().Add(-time.Hour))
		if want := []connector.OrderState{connector.StateCancelled, connector.StateFilled}[n]; err != nil || len(got.Orders) != 1 || got.Orders[0].State != want {
			t.Errorf("%+v, %v, want %s", got, err, want)
		}
	}
}

// hold opens a position of another tool.
func hold(t *testing.T, b *testkit.Broker, symbol string, side connector.Side) {
	t.Helper()
	if _, err := b.Submit(testkit.Order{Symbol: symbol, Side: side, Kind: connector.Market, Volume: connector.MustDecimal("0.02")}); err != nil {
		t.Fatal(err)
	}
}

// Hedge mode is not supported, but both positions of a symbol are seen, and
// each can be closed and protected.
func TestBothLegs(t *testing.T) {
	r, f := build(t)
	r.Broker.SetKey(testkit.Key{Hedge: true})
	f.short = testkit.NewBroker(testkit.Options{Balance: connector.MustDecimal("10000"), Instruments: f.b.Instruments()})
	for range 1000 { // its ids are others
		f.short.Move(connector.Deposit, "", connector.MustDecimal("1"))
	}
	hold(t, f.b, "ETHUSDT", connector.Buy)
	hold(t, f.short, "ETHUSDT", connector.Sell)
	if s := connect(t, r, live); s.CloseOnly != connector.AccountMode {
		t.Fatalf("%+v", s)
	}
	ps, err := r.Connector.Positions(t.Context())
	if err != nil || len(ps) != 2 || ps[0].ID != "ETHUSDT" || ps[1].ID != "ETHUSDT:short" || ps[1].Side != connector.Sell {
		t.Fatalf("%+v, %v", ps, err)
	}
	// A look at another symbol does not change what is known of this one.
	m := r.Connector.(connector.Modifier)
	m.Modify(t.Context(), connector.ModifyRequest{TargetKind: connector.TargetPosition, TargetID: "BTCUSDT", SL: number("50000")})
	m.Modify(t.Context(), connector.ModifyRequest{TargetKind: connector.TargetPosition, TargetID: "ETHUSDT:short", SL: number("3500")})
	if p := f.short.Positions()[0]; p.SL == nil || f.b.Positions()[0].SL != nil {
		t.Errorf("the stop went to the wrong position: %+v", p)
	}
	for n, p := range slices.Backward(ps) {
		o := r.Connector.Close(t.Context(), connector.CloseRequest{Reference: ref(n), Symbol: p.Symbol, Side: p.Side, Volume: p.Volume})
		if o.Status() != "filled" {
			t.Errorf("%s: %s %s", p.ID, o.Status(), o.Text())
		}
	}
	if ps, err = r.Connector.Positions(t.Context()); err != nil || len(ps) != 0 {
		t.Errorf("%+v, %v", ps, err)
	}
}

// A symbol without hedge mode stays so when another one is read.
func TestOneWayStays(t *testing.T) {
	r, f := build(t)
	hold(t, f.b, "ETHUSDT", connector.Buy)
	connect(t, r, live)
	if _, err := r.Connector.Positions(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.Connector.(connector.Modifier).Modify(t.Context(), connector.ModifyRequest{TargetKind: connector.TargetPosition, TargetID: "BTCUSDT", SL: number("50000")})
	if o := r.Connector.Close(t.Context(), connector.CloseRequest{Reference: ref(1), Symbol: "ETHUSDT", Side: connector.Buy, Volume: connector.MustDecimal("0.02")}); o.Status() != "filled" {
		t.Errorf("%s %s", o.Status(), o.Text())
	}
}

// The platform gives a read of the history two seconds and asks again. A month
// with many trades on a slow connection must be there after a few tries, and
// then every read is quick.
func TestHistoryInTime(t *testing.T) {
	r, f := build(t)
	r.Env.RateBudget = 20
	connect(t, r, live)
	const n = 1200
	for i := range n {
		if _, err := r.Broker.Submit(testkit.Order{Symbol: "BTCUSDT", Side: []connector.Side{connector.Buy, connector.Sell}[i%2], Kind: connector.Market, Volume: connector.MustDecimal("0.001")}); err != nil {
			t.Fatal(err)
		}
		if i%100 == 99 {
			r.Broker.Move(connector.Interest, "BTCUSDT", connector.MustDecimal("-0.01"))
			r.Broker.Age(8 * time.Hour) // all in one week: more than one read can take
		}
	}
	f.slow = 150 * time.Millisecond
	since := time.Now().Add(-30 * 24 * time.Hour)
	read := func() (deals, ops int, err error) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		cursor, more := "", true
		for more {
			p, err := r.Connector.Deals(ctx, since, cursor)
			if err != nil {
				return 0, 0, err
			}
			deals, cursor, more = deals+len(p.Deals), p.NextCursor, p.HasMore
		}
		b, err := r.Connector.(connector.BalanceOpsProvider).BalanceOps(ctx, since)
		return deals, len(b.Ops), err
	}
	tries := 1
	deals, ops, err := read()
	for ; err != nil && tries < 6; tries++ {
		deals, ops, err = read()
	}
	if err != nil || deals != n || ops != n/100 {
		t.Fatalf("after %d tries: %d deals, %d operations, %v", tries, deals, ops, err)
	}
	start := time.Now()
	r.Broker.Move(connector.Deposit, "", connector.MustDecimal("5"))
	hold(t, r.Broker, "BTCUSDT", connector.Buy)
	if deals, ops, err = read(); err != nil || deals != n+1 || ops != n/100+1 || time.Since(start) > time.Second {
		t.Errorf("the next read: %d deals, %d operations, %s, %v", deals, ops, time.Since(start), err)
	}
}

func dealsSince(t *testing.T, r *testkit.Rig, age time.Duration) int {
	t.Helper()
	p, err := r.Connector.Deals(t.Context(), time.Now().Add(-age), "")
	if err != nil {
		t.Fatal(err)
	}
	return len(p.Deals)
}

// Our clock was ahead for a moment: later trades are seen all the same.
func TestClockAhead(t *testing.T) {
	for _, step := range []time.Duration{20 * time.Minute, 5 * time.Hour} {
		for _, first := range []bool{false, true} {
			r, f := build(t)
			connect(t, r, live)
			hold(t, f.b, "BTCUSDT", connector.Buy)
			if !first && dealsSince(t, r, time.Hour) != 1 {
				t.Fatal("no deal")
			}
			api := r.Connector.(*Connector).api
			api.mu.Lock()
			api.offset += step
			api.mu.Unlock()
			if n := dealsSince(t, r, time.Hour); n != 1 {
				t.Errorf("%s, first %t: %d deals of 1", step, first, n)
			}
			hold(t, f.b, "BTCUSDT", connector.Buy)
			if n := dealsSince(t, r, time.Hour); n != 2 {
				t.Errorf("%s, first %t: %d deals of 2", step, first, n)
			}
		}
	}
}

// Bybit can write a trade into the log late: some minutes are read again every
// time, a day now and then.
func TestLateLine(t *testing.T) {
	for late, soon := range map[time.Duration]bool{10 * time.Minute: true, 5 * time.Hour: false} {
		r, f := build(t)
		connect(t, r, live)
		dealsSince(t, r, 48*time.Hour)
		hold(t, f.b, "BTCUSDT", connector.Buy)
		f.b.Age(late)
		for range 300 { // more than a step
			hold(t, f.b, "ETHUSDT", connector.Buy)
			hold(t, f.b, "ETHUSDT", connector.Sell)
		}
		if !soon {
			f.b.Age(2 * time.Hour)
		}
		if n := dealsSince(t, r, 48*time.Hour); (n == 601) != soon {
			t.Errorf("%s late: %d deals", late, n)
		}
		l := r.Connector.(*Connector).api.log
		l.checked = l.checked.Add(-time.Hour)
		n, asked := 0, 0
		for ; n != 601 && asked < 20; asked++ {
			n = dealsSince(t, r, 48*time.Hour)
		}
		if n != 601 {
			t.Errorf("%s late, after a while: %d deals", late, n)
		}
		for range 20 {
			n = dealsSince(t, r, 48*time.Hour)
		}
		if n != 601 || !l.again.IsZero() {
			t.Errorf("%s late, at the end: %d deals, still at %s", late, n, l.again)
		}
	}
}

// The second look is an extra: its failure takes nothing away.
func TestSecondLookFails(t *testing.T) {
	r, f := build(t)
	connect(t, r, live)
	hold(t, f.b, "BTCUSDT", connector.Buy)
	dealsSince(t, r, 48*time.Hour)
	l := r.Connector.(*Connector).api.log
	l.checked = l.checked.Add(-time.Hour)
	r.Server.Inject(testkit.Fault{Path: "/v5/account/transaction-log", Skip: 2, Times: -1, Before: testkit.Status(http.StatusBadGateway)})
	if n := dealsSince(t, r, 48*time.Hour); n != 1 {
		t.Errorf("%d deals of 1", n)
	}
	if asked := r.Server.Count(http.MethodGet, "/v5/account/transaction-log"); l.checked.Before(time.Now().Add(-time.Minute)) || !l.again.IsZero() {
		t.Errorf("there was no second look, or it did not end (%d requests)", asked)
	}
}

// What is remembered is right for every window, in any order.
func TestWindows(t *testing.T) {
	r, f := build(t)
	connect(t, r, live)
	for range 30 {
		for range 5 {
			hold(t, f.b, "BTCUSDT", connector.Buy)
		}
		f.b.Age(5 * 24 * time.Hour)
	}
	for _, days := range []int{3, 150, 5, 69, 71, 90, 2, 149, 30, 200} {
		since := time.Now().Add(-time.Duration(days) * 24 * time.Hour)
		want := 0
		for _, x := range f.b.Fills() {
			if x.Time.UnixMilli() >= since.UnixMilli() {
				want++
			}
		}
		if p, err := r.Connector.Deals(t.Context(), since, ""); err != nil || len(p.Deals) != want {
			t.Errorf("%d days: %d deals of %d, %v", days, len(p.Deals), want, err)
		}
	}
}

// Many readers whose time is over early: nothing is lost or doubled.
func TestReadersTogether(t *testing.T) {
	r, f := build(t)
	connect(t, r, live)
	for i := range 300 {
		hold(t, f.b, "ETHUSDT", []connector.Side{connector.Buy, connector.Sell}[i%2])
		if i%50 == 0 {
			f.b.Age(10 * time.Minute)
		}
	}
	f.slow = time.Millisecond
	var all sync.WaitGroup
	for g := range 8 {
		all.Go(func() {
			for i := range 20 {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(1+(g*7+i*3)%25)*time.Millisecond)
				p, err := r.Connector.Deals(ctx, time.Now().Add(-time.Duration(1+i)*24*time.Hour), "")
				if err == nil && len(p.Deals) < 300 {
					t.Errorf("%d deals", len(p.Deals))
				}
				cancel()
			}
		})
	}
	for range 20 {
		hold(t, f.b, "BTCUSDT", connector.Buy)
		time.Sleep(3 * time.Millisecond)
	}
	all.Wait()
	if n := dealsSince(t, r, 48*time.Hour); n != 320 {
		t.Errorf("%d deals of 320", n)
	}
}

// An account without an answer about its USDT has no balance of zero.
func TestNoBalance(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	r.Server.Inject(testkit.Fault{Path: "/v5/account/wallet-balance", Before: func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"retCode":0,"retMsg":"OK","result":{"list":[{"accountType":"UNIFIED","coin":[]}]}}`)
	}})
	if a, err := r.Connector.Account(t.Context()); err == nil {
		t.Errorf("%+v, want an error", a)
	}
}

// What Bybit's own liquidation did is a deal too.
func TestLiquidation(t *testing.T) {
	for _, kind := range []string{"LIQUIDATION", "ADL"} {
		var e entry
		if err := json.Unmarshal([]byte(`{"id":"1","type":"`+kind+`","category":"linear","symbol":"BTCUSDT","side":"Sell","qty":"1","size":"0","tradeId":"x","tradePrice":"1","fee":"0.1","cashFlow":"-5","change":"-5.1","transactionTime":"1700000000000"}`), &e); err != nil {
			t.Fatal(err)
		}
		if d, err := deal(e); !e.trade() || err != nil || d.Entry != connector.EntryOut || d.Profit.String() != "-5" {
			t.Errorf("%s: %+v, %v", kind, d, err)
		}
	}
}

func TestStatusOfErrors(t *testing.T) {
	for _, c := range []struct {
		code int
		want string
	}{{10006, "rejected"}, {10000, "uncertain"}, {10016, "uncertain"}, {110079, "uncertain"}, {110072, "uncertain"}, {110030, "uncertain"}, {10014, "uncertain"}, {170146, "uncertain"}, {4242, "uncertain"},
		{110007, "rejected"}, {110001, "rejected"}, {10001, "rejected"}, {10005, "rejected"}, {110094, "rejected"}} {
		r, _ := build(t)
		connect(t, r, live)
		r.Server.Inject(testkit.Fault{Method: http.MethodPost, Before: say(c.code, "x")})
		if o := r.Connector.Place(t.Context(), buy(1)); o.Status() != c.want {
			t.Errorf("%d: %s", c.code, o.Status())
		}
	}
}

func answerOnce(t *testing.T, status int, header http.Header, body string) error {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for k, v := range header {
			w.Header()[k] = v
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	defer s.Close()
	c := &client{http: New(nil).http, base: s.URL, pace: newPacer(100)}
	return c.get(t.Context(), pathOpen, nil, nil)
}

func TestLimits(t *testing.T) {
	soon := http.Header{"X-Bapi-Limit-Reset-Timestamp": {ms(time.Now().Add(5 * time.Second))}}
	for _, c := range []struct {
		status int
		header http.Header
		body   string
		wait   time.Duration // 0: no rate limit
	}{
		{429, nil, "", time.Second},
		{200, soon, `{"retCode":10006,"retMsg":"Too many visits!","result":{}}`, 5 * time.Second},
		{403, nil, "403, access too frequent", banned},
		{403, nil, "The Amazon CloudFront distribution is configured to block access from your country", 0},
		{302, http.Header{"Location": {"https://example.com"}}, "", 0},
		{200, nil, `{}`, 0},
	} {
		err := answerOnce(t, c.status, c.header, c.body)
		l, ok := err.(*connector.RateLimitedError)
		if err == nil || ok != (c.wait > 0) || ok && (l.RetryAfter-c.wait).Abs() > time.Second {
			t.Errorf("%d %q: %#v", c.status, c.body, err)
		}
	}
}

// Reads are spread; an order goes at once.
func TestPacer(t *testing.T) {
	p := newPacer(20)
	start := time.Now()
	for range 15 { // half a second's worth is free
		if err := p.wait(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d < 150*time.Millisecond || d > time.Second {
		t.Errorf("15 requests took %s", d)
	}
	start = time.Now()
	if err := p.wait(urgent(t.Context())); err != nil || time.Since(start) > 20*time.Millisecond {
		t.Errorf("an order waited %s, %v", time.Since(start), err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if p.wait(ctx) == nil {
		t.Error("it ignores the end of the call")
	}
}

func TestBook(t *testing.T) {
	read := func(s string) (connector.PendingOrder, error) {
		var o order
		if err := json.Unmarshal([]byte(s), &o); err != nil {
			t.Fatal(err)
		}
		return pendingOrder(o)
	}
	const base = `"orderId":"1","symbol":"BTCUSDT","side":"Sell","qty":"3","cumExecQty":"1","createdTime":"1700000000000",`
	p, err := read(`{` + base + `"orderStatus":"Untriggered","orderType":"Limit","price":"10","triggerPrice":"11","timeInForce":"GTC"}`)
	if err != nil || p.Kind != connector.StopLimit || p.Price.String() != "10" || p.StopPrice.String() != "11" || p.Volume.String() != "2" {
		t.Errorf("%+v, %v", p, err)
	}
	p, err = read(`{` + base + `"orderStatus":"New","orderType":"Limit","price":"10","triggerPrice":"","timeInForce":"PostOnly","takeProfit":"0.00"}`)
	if err != nil || p.Kind != connector.Limit || p.TIF != connector.GTC || p.TP != nil {
		t.Errorf("%+v, %v", p, err)
	}
	if _, err = read(`{"orderId":"1","side":"Buy","orderStatus":"New"}`); err == nil {
		t.Error("an order without a volume was taken")
	}
}

// A price that did not change keeps its time, or a feed that stands still would
// look alive.
func TestQuoteTime(t *testing.T) {
	r, f := build(t)
	connect(t, r, live)
	read := func() connector.Quote {
		time.Sleep(5 * time.Millisecond)
		q, err := r.Connector.Quotes(t.Context(), []string{"BTCUSDT"})
		if err != nil || len(q) != 1 {
			t.Fatalf("%+v, %v", q, err)
		}
		return q[0]
	}
	first := read()
	if again := read(); !again.Time.Equal(first.Time) || first.Time.IsZero() {
		t.Errorf("the time went from %s to %s", first.Time, again.Time)
	}
	f.b.SetPrice("BTCUSDT", first.Bid, connector.MustDecimal("60000.2"))
	if moved := read(); !moved.Time.After(first.Time) {
		t.Errorf("a new price has the old time %s", moved.Time)
	}
	// The same prices in a market that is alive.
	before := read()
	for name, change := range map[string]func(){"volume": func() { f.bidSize = "7.25" }, "another": func() { f.bidSize = "0.5" }} {
		change()
		now := read()
		if !now.Time.After(before.Time) || !now.Bid.Equal(before.Bid) || !now.Ask.Equal(before.Ask) {
			t.Errorf("%s: %+v after %+v", name, now, before)
		}
		if still := read(); !still.Time.Equal(now.Time) {
			t.Errorf("%s: the time went on from %s to %s", name, now.Time, still.Time)
		}
		before = now
	}
	// A trade does not say that the order book is current.
	f.last = "59999.9"
	if still := read(); !still.Time.Equal(before.Time) {
		t.Errorf("a trade moved the time from %s to %s", before.Time, still.Time)
	}
}

func TestSymbols(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	list, err := r.Connector.Symbols(t.Context())
	var names []string
	for _, s := range list {
		names = append(names, s.Name)
	}
	if err != nil || !slices.Equal(names, []string{"BTCUSDT", "ETHUSDT", "BTCUSDT-25JUN27", "NEWUSDT"}) || list[0].Digits != 1 {
		t.Errorf("%v, %+v, %v", names, list, err)
	}
	// Without the contracts before their launch the others are still there.
	r.Server.Inject(testkit.Fault{Path: "/v5/market/instruments-info", Skip: 2, Times: -1, Before: say(10001, "x")})
	if some, err := r.Connector.Symbols(t.Context()); err != nil || len(some) != 3 {
		t.Errorf("%d symbols, %v", len(some), err)
	}
	r.Server.Heal()
	// What is not traded here can be closed: a user may hold it.
	for n, want := range []connector.TradeDirections{connector.Both, connector.Both, connector.CloseOnly, connector.CloseOnly} {
		if list[n].TradeDirections != want {
			t.Errorf("%s: %s, want %s", list[n].Name, list[n].TradeDirections, want)
		}
	}
	q, err := r.Connector.Quotes(t.Context(), []string{"NOSUCH", "ETHUSDT"})
	if err != nil || len(q) != 1 || q[0].Symbol != "ETHUSDT" {
		t.Errorf("%+v, %v", q, err)
	}
	if q, err = r.Connector.Quotes(t.Context(), []string{"A", "B", "ETHUSDT", "BTCUSDT"}); err != nil || len(q) != 2 {
		t.Errorf("%+v, %v", q, err)
	}
}

// The platform reads money with at most 8 decimals and drops an answer with
// more; Bybit gives more.
func TestMoneyDecimals(t *testing.T) {
	for in, want := range map[string]string{"-5": "-5", "0.10": "0.10", "1.12345678": "1.12345678", "10000.123456789": "10000.12345679", "-0.0512345678901": "-0.05123457", "-0.000000001": "0.00000000", "": "0"} {
		var n num
		if err := json.Unmarshal([]byte(strconv.Quote(in)), &n); err != nil {
			t.Fatal(err)
		}
		if got := n.money().String(); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
	for _, c := range [][3]string{{"0", "0", "0"}, {"10", "0", "10"}, {"1.1", "-0.05", "1.15"}, {"0.03", "0.01", "0.02"}} {
		if d, err := minus(connector.MustDecimal(c[0]), connector.MustDecimal(c[1])); err != nil || d.String() != c[2] {
			t.Errorf("%s - %s: %s, %v", c[0], c[1], d, err)
		}
	}
	r, _ := build(t)
	connect(t, r, live)
	if a, err := r.Connector.Account(t.Context()); err != nil || a.Margin.String() != "0" {
		t.Errorf("no position: margin %s, %v", a.Margin, err)
	}
	r.Server.Inject(testkit.Fault{Path: "/v5/account/wallet-balance", Before: func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"retCode":0,"retMsg":"OK","result":{"list":[{"accountType":"UNIFIED","coin":[{"coin":"USDT","walletBalance":"100.123456789","equity":"99.98765432109","totalOrderIM":"0.0000000011","totalPositionIM":"1.1"}]}]}}`)
	}})
	a, err := r.Connector.Account(t.Context())
	if err != nil || a.Balance.String() != "100.12345679" || a.Equity.String() != "99.98765432" || a.Margin.String() != "1.10000000" {
		t.Errorf("%+v, %v", a, err)
	}
	var e entry
	line := `{"side":"Buy","qty":"1","size":"1","tradeId":"x","tradePrice":"1","fee":"0.0512345678901","cashFlow":"-0.123456789","transactionTime":"1700000000000"}`
	if err := json.Unmarshal([]byte(line), &e); err != nil {
		t.Fatal(err)
	}
	if d, err := deal(e); err != nil || d.Fee.String() != "-0.05123457" || d.Profit.String() != "-0.12345679" {
		t.Errorf("%+v, %v", d, err)
	}
}

// refresh is what the platform asks for with every refresh of an account.
func refresh(t *testing.T, c connector.Connector) (b connector.Book, ps []connector.Position, deals []connector.Deal) {
	t.Helper()
	ctx := t.Context()
	_, err1 := c.Account(ctx)
	_, err2 := c.Quotes(ctx, []string{"BTCUSDT"})
	b, err3 := c.Orders(ctx)
	ps, err4 := c.Positions(ctx)
	page, err5 := c.Deals(ctx, time.Now().Add(-time.Hour), "")
	_, err6 := c.(connector.BalanceOpsProvider).BalanceOps(ctx, time.Now().Add(-time.Hour))
	if err := errors.Join(err1, err2, err3, err4, err5, err6); err != nil {
		t.Fatal(err)
	}
	return b, ps, page.Deals
}

// A refresh takes as long as two answers of Bybit, not six: everything that the
// platform does waits behind it.
func TestRefreshAsksAtTheSameTime(t *testing.T) {
	r, f := build(t)
	connect(t, r, live)
	refresh(t, r.Connector) // the symbols and the start of the log are known now
	f.slow = 200 * time.Millisecond
	start := time.Now()
	refresh(t, r.Connector)
	if took := time.Since(start); took > 3*f.slow {
		t.Errorf("a refresh took %s with answers after %s", took, f.slow)
	}
}

// An answer that was asked for before an order is not used after it, and each
// refresh shows what is there now.
func TestRefreshIsNotOld(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	ctx := t.Context()
	refresh(t, r.Connector)
	for n := range 3 {
		if _, err := r.Connector.Account(ctx); err != nil { // starts to read
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
		if out := r.Connector.Place(ctx, buy(900+n)); out.Status() != "filled" {
			t.Fatalf("%s %s", out.Status(), out.Text())
		}
		want := connector.MustDecimal(fmt.Sprintf("0.0%d", n+1))
		ps, err := r.Connector.Positions(ctx)
		if err != nil || len(ps) != 1 || !ps[0].Volume.Equal(want) {
			t.Fatalf("after order %d: %+v, %v", n, ps, err)
		}
		if _, ps, deals := refresh(t, r.Connector); len(ps) != 1 || !ps[0].Volume.Equal(want) || len(deals) != n+1 {
			t.Fatalf("refresh after order %d: %+v, %d deals", n, ps, len(deals))
		}
	}
	// The second call after one for the account reads again.
	refresh(t, r.Connector)
	r.Server.Inject(testkit.Fault{Path: "/v5/position/list", Before: testkit.Status(http.StatusBadGateway)})
	if _, err := r.Connector.Positions(ctx); err == nil {
		t.Error("an answer was used twice")
	}
}

// A close asks for the account and the positions only. It must not wait for the
// open orders, and a fault that is over must not come back.
func TestCloseDoesNotWaitForOrders(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	ctx := t.Context()
	if o := r.Connector.Place(ctx, buy(950)); o.Status() != "filled" {
		t.Fatal(o.Status(), o.Text())
	}
	r.Server.Inject(testkit.Fault{Path: pathOpen, Times: -1, Before: func(http.ResponseWriter, *http.Request) { time.Sleep(3 * time.Second) }})
	start := time.Now()
	if _, err := r.Connector.Account(ctx); err != nil {
		t.Fatal(err)
	}
	if ps, err := r.Connector.Positions(ctx); err != nil || len(ps) != 1 || time.Since(start) > 2*time.Second {
		t.Errorf("%+v, %v after %s", ps, err, time.Since(start))
	}
	r.Server.Heal()
	r.Server.Inject(testkit.Fault{Path: "/v5/position/list", Before: testkit.Status(http.StatusBadGateway)})
	if _, err := r.Connector.Account(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // the round got the fault
	if _, err := r.Connector.Orders(ctx); err != nil {
		t.Fatal(err)
	}
	if ps, err := r.Connector.Positions(ctx); err != nil || len(ps) != 1 {
		t.Errorf("after the fault: %+v, %v", ps, err)
	}
}

// Orders that are read now make the positions of the round too old: an order
// that was filled in between would be in neither list.
func TestPositionsAreNotOlderThanOrders(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	ctx := t.Context()
	if _, err := r.Connector.Account(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	for range 2 { // two readers; the second one asks Bybit
		if _, err := r.Connector.Orders(ctx); err != nil {
			t.Fatal(err)
		}
	}
	before := r.Server.Count(http.MethodGet, "/v5/position/list")
	if _, err := r.Connector.Positions(ctx); err != nil {
		t.Fatal(err)
	}
	if n := r.Server.Count(http.MethodGet, "/v5/position/list"); n == before {
		t.Error("older positions were used")
	}
}

// The same when the round failed to read the orders and they are read again.
func TestPositionsAfterFailedOrders(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	ctx := t.Context()
	r.Server.Inject(testkit.Fault{Path: pathOpen, Before: testkit.Status(http.StatusBadGateway)})
	if _, err := r.Connector.Account(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if _, err := r.Connector.Orders(ctx); err != nil {
		t.Fatal(err)
	}
	before := r.Server.Count(http.MethodGet, "/v5/position/list")
	if _, err := r.Connector.Positions(ctx); err != nil {
		t.Fatal(err)
	}
	if n := r.Server.Count(http.MethodGet, "/v5/position/list"); n == before {
		t.Error("older positions were used")
	}
}

// The evidence of this month is there while the whole history is read, also
// right after a start and when a request of that hangs.
func TestMonthBesideWholeHistory(t *testing.T) {
	r, f := build(t)
	hold(t, f.b, "BTCUSDT", connector.Buy)
	f.b.Age(20 * 24 * time.Hour)
	connect(t, r, live)
	ctx := t.Context()
	r.Server.Inject(testkit.Fault{Path: "/v5/account/transaction-log", Skip: 3, Times: 2, Before: func(http.ResponseWriter, *http.Request) { time.Sleep(3 * time.Second) }})
	if _, err := r.Connector.Deals(ctx, time.Unix(1, 0), ""); !errors.Is(err, errReading) {
		t.Fatal(err)
	}
	start := time.Now()
	p, err := r.Connector.Deals(ctx, time.Now().Add(-31*24*time.Hour), "")
	if err != nil || len(p.Deals) != 1 || time.Since(start) > 2*time.Second {
		t.Errorf("%d deals, %v after %s", len(p.Deals), err, time.Since(start))
	}
}

// Bybit refuses what is older than it keeps. The history then starts there and
// says so, and the read ends.
func TestHistoryStartsWhereBybitRefuses(t *testing.T) {
	for _, days := range []int{60, 100, 300, 700} {
		t.Run(strconv.Itoa(days), func(t *testing.T) {
			t.Parallel()
			r, f := build(t)
			hold(t, f.b, "BTCUSDT", connector.Buy)
			f.b.Age(20 * 24 * time.Hour)
			f.keeps = time.Duration(days) * 24 * time.Hour
			connect(t, r, demo)
			var p connector.DealPage
			var err error
			for start := time.Now(); time.Since(start) < 20*time.Second; {
				if p, err = r.Connector.Deals(t.Context(), time.Unix(1, 0), ""); !errors.Is(err, errReading) {
					break
				}
			}
			if err != nil || len(p.Deals) != 1 {
				t.Fatalf("%d deals, %v", len(p.Deals), err)
			}
			if age := time.Since(p.HistoryFrom); age > f.keeps || age < f.keeps-15*24*time.Hour {
				t.Errorf("the history starts %s ago, Bybit keeps %s", age, f.keeps)
			}
			if next, err := r.Connector.Deals(t.Context(), time.Unix(1, 0), p.NextCursor); err != nil || next.HistoryFrom.Sub(p.HistoryFrom).Abs() > time.Minute {
				t.Errorf("the next page says %s, %v", next.HistoryFrom, err)
			}
			ops, err := r.Connector.(connector.BalanceOpsProvider).BalanceOps(t.Context(), time.Unix(1, 0))
			if err != nil || !ops.CoveredFrom.Equal(p.HistoryFrom) && ops.CoveredFrom.Sub(p.HistoryFrom).Abs() > time.Minute {
				t.Errorf("balance operations from %s, %v, deals from %s", ops.CoveredFrom, err, p.HistoryFrom)
			}
		})
	}
}

// The trade history asks for everything that Bybit keeps. That takes longer
// than a call may, must not hold up a refresh, and is there a moment later.
func TestWholeHistory(t *testing.T) {
	r, f := build(t)
	hold(t, f.b, "BTCUSDT", connector.Buy)
	f.b.Age(600 * 24 * time.Hour)
	connect(t, r, live)
	f.slow = 20 * time.Millisecond
	refresh(t, r.Connector)
	start, tries := time.Now(), 0
	for {
		at := time.Now()
		p, err := r.Connector.Deals(t.Context(), time.Unix(1, 0), "")
		if took := time.Since(at); took > 2*fillWait+fillWait/2 {
			t.Fatalf("a call took %s", took)
		}
		if err == nil {
			if len(p.Deals) != 1 {
				t.Errorf("%d deals", len(p.Deals))
			}
			break
		}
		if tries++; !errors.Is(err, errReading) || time.Since(start) > 20*time.Second {
			t.Fatal(err)
		}
		at = time.Now()
		refresh(t, r.Connector)
		if took := time.Since(at); took > time.Second {
			t.Errorf("a refresh beside it took %s", took)
		}
	}
	t.Logf("there after %s and %d errors", time.Since(start), tries)
	// It stays: a refresh does not throw it away.
	refresh(t, r.Connector)
	before := r.Server.Count(http.MethodGet, "/v5/account/transaction-log")
	if p, err := r.Connector.Deals(t.Context(), time.Unix(1, 0), ""); err != nil || len(p.Deals) != 1 {
		t.Errorf("%d deals, %v", len(p.Deals), err)
	}
	if n := r.Server.Count(http.MethodGet, "/v5/account/transaction-log") - before; n > 3 {
		t.Errorf("%d requests for a history that was read", n)
	}
}
