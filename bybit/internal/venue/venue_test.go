package venue

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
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
	one := num{connector.MustDecimal("1"), true}
	x := fill{OrderID: "o", OrderLinkID: ref(1), Symbol: "BTCUSDT", ExecID: "x", ExecQty: one, ExecPrice: one, OrderQty: num{connector.MustDecimal("2"), true}, ExecTime: millis{now}}
	if f, err := found(ref(1), now, now, nil, []fill{x}); err == nil {
		t.Errorf("%+v, want an error", f)
	}
	if f, err := found(ref(1), now, now.Add(time.Hour), nil, []fill{x}); err != nil || f.Orders[0].State != connector.StateCancelled {
		t.Errorf("%+v, %v", f, err)
	}
	x.OrderQty = one
	if f, err := found(ref(1), now, now, nil, []fill{x}); err != nil || f.Orders[0].State != connector.StateFilled {
		t.Errorf("%+v, %v", f, err)
	}
	o := order{OrderID: "o", OrderLinkID: ref(1), OrderStatus: "Filled", CumExecQty: num{connector.MustDecimal("2"), true}}
	if f, err := found(ref(1), now, now, []order{o}, []fill{x}); err == nil {
		t.Errorf("an order with half its executions: %+v, want an error", f)
	}
}

func TestStatusOfErrors(t *testing.T) {
	for _, c := range []struct {
		code int
		want string
	}{{10000, "uncertain"}, {10016, "uncertain"}, {110079, "uncertain"}, {110072, "uncertain"}, {10014, "uncertain"}, {170146, "uncertain"}, {4242, "uncertain"},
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
	if err != nil || p.Kind != connector.StopLimit || p.Price.String() != "10" || p.StopPrice.String() != "11" || p.Volume.Cmp(connector.MustDecimal("2")) != 0 {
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

func TestSymbols(t *testing.T) {
	r, _ := build(t)
	connect(t, r, live)
	list, err := r.Connector.Symbols(t.Context())
	var names []string
	for _, s := range list {
		names = append(names, s.Name)
	}
	if err != nil || !slices.Equal(names, []string{"BTCUSDT", "ETHUSDT"}) || list[0].Digits != 1 {
		t.Errorf("%v, %+v, %v", names, list, err)
	}
	q, err := r.Connector.Quotes(t.Context(), []string{"NOSUCH", "ETHUSDT"})
	if err != nil || len(q) != 1 || q[0].Symbol != "ETHUSDT" {
		t.Errorf("%+v, %v", q, err)
	}
	if q, err = r.Connector.Quotes(t.Context(), []string{"A", "B", "ETHUSDT", "BTCUSDT"}); err != nil || len(q) != 2 {
		t.Errorf("%+v, %v", q, err)
	}
}
