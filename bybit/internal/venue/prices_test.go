package venue

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connector-go/connector/stream"
	"github.com/perkbridge/connectors/testkit"
)

// fakePrices is Bybit's public stream over the fake's broker.
type fakePrices struct {
	mute atomic.Bool  // says nothing about any symbol, and still answers pings
	cut  atomic.Bool  // ends the connections, once each
	held atomic.Int64 // how old the messages are, in nanoseconds

	mu   sync.Mutex
	said []string // the commands, without pings
}

func (p *fakePrices) count(command string) (n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.said {
		if s == command {
			n++
		}
	}
	return n
}

func (f *fake) streams(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v5/public/linear" {
		f.public(w, r)
		return
	}
	f.private(w, r)
}

func (f *fake) public(w http.ResponseWriter, r *http.Request) {
	p := f.prices
	if p == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	topics := map[string]string{} // and what was last said
	when := map[string]time.Time{}
	write := func(v any) {
		b, _ := json.Marshal(v)
		_ = conn.Write(ctx, websocket.MessageText, b)
	}
	go func() {
		for ; ctx.Err() == nil; time.Sleep(time.Millisecond) {
			if p.cut.CompareAndSwap(true, false) {
				_ = conn.CloseNow()
				return
			}
			if p.mute.Load() {
				continue
			}
			mu.Lock()
			for _, in := range f.b.Instruments() {
				topic := topTopic + in.Symbol
				last, ok := topics[topic]
				book := in.Bid.String() + " " + in.Ask.String()
				if !ok || last == book && time.Since(when[topic]) < 3*time.Second {
					continue
				}
				topics[topic], when[topic] = book, time.Now()
				write(dict{"topic": topic, "type": "snapshot", "ts": f.b.Now().Add(-time.Duration(p.held.Load())).UnixMilli(), "cts": 1,
					"data": dict{"s": in.Symbol, "b": [][]string{{in.Bid.String(), "1.5"}}, "a": [][]string{{in.Ask.String(), "2.5"}}, "u": 1, "seq": 1}})
			}
			mu.Unlock()
		}
	}()
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var c struct {
			Op   string
			Args []string
		}
		if json.Unmarshal(data, &c) != nil {
			return
		}
		mu.Lock()
		if c.Op == "ping" {
			write(dict{"success": true, "ret_msg": "pong", "op": "ping", "conn_id": "c"})
			mu.Unlock()
			continue
		}
		p.mu.Lock()
		p.said = append(p.said, c.Op+" "+strings.Join(c.Args, " "))
		p.mu.Unlock()
		for _, t := range c.Args {
			if c.Op == "subscribe" {
				topics[t] = ""
			} else {
				delete(topics, t)
			}
		}
		write(dict{"success": true, "ret_msg": "", "op": c.Op, "conn_id": "c"})
		mu.Unlock()
	}
}

const topBTC = "subscribe orderbook.1.BTCUSDT"

// priced is a connector whose quote of BTCUSDT comes from the stream already.
// The function reads the quote and says whether the list was asked.
func priced(t *testing.T) (*testkit.Rig, *fake, func() (connector.Quote, bool)) {
	t.Helper()
	r, f := build(t)
	f.prices = &fakePrices{}
	connect(t, r, demo)
	read := func() (connector.Quote, bool) {
		t.Helper()
		before := r.Server.Count(http.MethodGet, "/v5/market/tickers")
		q, err := r.Connector.Quotes(t.Context(), []string{"BTCUSDT"})
		if err != nil || len(q) != 1 || q[0].Symbol != "BTCUSDT" || q[0].DataQuality != connector.Fresh {
			t.Fatalf("%+v, %v", q, err)
		}
		return q[0], r.Server.Count(http.MethodGet, "/v5/market/tickers") > before
	}
	if _, asked := read(); !asked {
		t.Error("the first quote did not come from the list")
	}
	eventually(t, "a quote from the stream", func() bool { _, asked := read(); return !asked })
	return r, f, read
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("never: " + what)
		}
	}
}

// A new price comes with the stream, without a request, and a price that stands
// still keeps its time although Bybit repeats it.
func TestPriceStream(t *testing.T) {
	t.Parallel()
	r, f, read := priced(t)
	first, _ := read()
	f.b.SetPrice("BTCUSDT", first.Bid, connector.MustDecimal("60000.2"))
	began := time.Now()
	eventually(t, "the new price", func() bool {
		q, asked := read()
		if asked {
			t.Error("the list was asked")
		}
		return q.Ask.Equal(connector.MustDecimal("60000.2")) && q.Time.After(first.Time)
	})
	if took := time.Since(began); took > time.Second {
		t.Errorf("it took %s", took)
	}
	moved, _ := read()
	for range 50 { // longer than a quote counts
		time.Sleep(100 * time.Millisecond)
		if q, asked := read(); asked || !q.Time.Equal(moved.Time) {
			t.Fatalf("asked %v, the time went from %s to %s", asked, moved.Time, q.Time)
		}
	}
	// A refresh of the account does not ask for it either.
	before := r.Server.Count(http.MethodGet, "/v5/market/tickers")
	if _, err := r.Connector.Account(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Connector.Positions(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := r.Server.Count(http.MethodGet, "/v5/market/tickers") - before; n != 0 {
		t.Errorf("%d requests for quotes", n)
	}
}

// A stream that lives and says nothing about a symbol: the list answers, and the
// topic is asked for again.
func TestPriceStreamLosesTopic(t *testing.T) {
	t.Parallel()
	_, f, read := priced(t)
	topics := f.prices.count(topBTC)
	f.prices.mute.Store(true)
	f.b.SetPrice("BTCUSDT", connector.MustDecimal("61000"), connector.MustDecimal("61000.1"))
	began := time.Now()
	eventually(t, "the list", func() bool { _, asked := read(); return asked })
	if took := time.Since(began); took > priceAge+time.Second {
		t.Errorf("it took %s", took)
	}
	if q, _ := read(); !q.Bid.Equal(connector.MustDecimal("61000")) {
		t.Errorf("%+v", q)
	}
	eventually(t, "the topic again", func() bool { read(); return f.prices.count(topBTC) > topics })
	f.prices.mute.Store(false)
	eventually(t, "the stream", func() bool { _, asked := read(); return !asked })
}

// Messages that were held up on the way are old prices.
func TestPriceStreamHeldUp(t *testing.T) {
	t.Parallel()
	_, f, read := priced(t)
	f.prices.held.Store(int64(6 * time.Second))
	f.b.SetPrice("BTCUSDT", connector.MustDecimal("61000"), connector.MustDecimal("61000.1"))
	eventually(t, "the list", func() bool { _, asked := read(); return asked })
}

// When the connection breaks the list answers at once. The next one has all
// symbols, and a price that stood still meanwhile keeps its time.
func TestPriceStreamComesBack(t *testing.T) {
	t.Parallel()
	_, f, read := priced(t)
	first, _ := read()
	topics := f.prices.count(topBTC)
	f.prices.cut.Store(true)
	eventually(t, "the list", func() bool { _, asked := read(); return asked })
	if q, _ := read(); !q.Time.Equal(first.Time) {
		t.Errorf("the time went from %s to %s", first.Time, q.Time)
	}
	eventually(t, "the stream", func() bool { _, asked := read(); return !asked })
	if q, _ := read(); !q.Time.Equal(first.Time) || f.prices.count(topBTC) <= topics {
		t.Errorf("the time went from %s to %s; asked for the topic %d times, %d before", first.Time, q.Time, f.prices.count(topBTC), topics)
	}
}

// A symbol that nobody asks for leaves the stream.
func TestPriceStreamLeaves(t *testing.T) {
	t.Parallel()
	r, f, _ := priced(t)
	p := r.Connector.(*Connector).api.prices
	p.mu.Lock()
	p.wanted["BTCUSDT"].asked = time.Now().Add(-wantedFor - time.Second)
	p.mu.Unlock()
	eventually(t, "the end of the topic", func() bool { return f.prices.count("unsubscribe orderbook.1.BTCUSDT") > 0 })
	eventually(t, "the end of the quote", func() bool { _, ok := p.latest.Get("BTCUSDT"); return !ok })
	if feed, ok := p.still("BTCUSDT"); feed != nil || ok {
		t.Error("the end is asked for with every message")
	}
}

// A symbol in use stays on the stream.
func TestPriceStreamStays(t *testing.T) {
	t.Parallel()
	r, _, read := priced(t)
	p := r.Connector.(*Connector).api.prices
	p.mu.Lock()
	old := time.Now().Add(-wantedFor / 2)
	p.wanted["BTCUSDT"].asked = old
	p.mu.Unlock()
	read()
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.wanted["BTCUSDT"].asked.After(old) {
		t.Error("a call for the quote does not count")
	}
}

// A topic that could not be asked for is asked for with the next call.
func TestPriceStreamUnsent(t *testing.T) {
	p := newPriceFeed(time.Now, func(q connector.Quote, _ string) connector.Quote { return q })
	s, err := stream.Start(streamOf(p, nil))
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	p.use(s)
	p.want([]connector.Quote{{Symbol: "BTCUSDT"}})
	eventually(t, "the topic is unsent", func() bool { p.mu.Lock(); defer p.mu.Unlock(); return p.wanted["BTCUSDT"].sent.IsZero() })
}

// A login that Bybit refuses ends the streams, which it would refuse too.
func TestLockedEndsStreams(t *testing.T) {
	r, _, _ := priced(t)
	c := r.Connector.(*Connector)
	c.api.key, _ = r.BadLogin.Get("api_key")
	s, err := c.check(t.Context(), c.api, testUID)
	if err != nil || s.State != connector.Locked || len(c.api.feeds) != 0 {
		t.Errorf("%+v, %v, %d streams", s, err, len(c.api.feeds))
	}
}

// Only what the list knows is asked for, and not more than the most.
func TestPriceStreamWants(t *testing.T) {
	t.Parallel()
	r, f := build(t)
	f.prices = &fakePrices{}
	connect(t, r, demo)
	if q, err := r.Connector.Quotes(t.Context(), []string{"NOSUCH", "BTCUSDT", "BTCUSDT"}); err != nil || len(q) != 1 {
		t.Errorf("%+v, %v", q, err)
	}
	eventually(t, "the topic", func() bool { return f.prices.count(topBTC) > 0 })
	if n := f.prices.count("subscribe orderbook.1.NOSUCH"); n != 0 {
		t.Error("an unknown symbol was asked for")
	}
	p := newPriceFeed(time.Now, func(q connector.Quote, _ string) connector.Quote { return q })
	for i := range maxWanted + 5 {
		p.want([]connector.Quote{{Symbol: "S" + strconv.Itoa(i)}})
	}
	if len(p.wanted) != maxWanted {
		t.Errorf("%d symbols", len(p.wanted))
	}
	p.wanted["S0"].asked = time.Now().Add(-wantedFor - time.Second)
	p.want([]connector.Quote{{Symbol: "NEW"}})
	if p.wanted["NEW"] == nil || p.wanted["S0"] != nil {
		t.Error("an old symbol keeps the place of a new one")
	}
}

// With the account ended no stream stays open or opens again.
func TestPriceStreamEnds(t *testing.T) {
	t.Parallel()
	r, _, _ := priced(t)
	c := r.Connector.(*Connector)
	api := c.api
	if err := c.Disconnect(t.Context()); err != nil {
		t.Fatal(err)
	}
	api.listen()
	if _, ok := api.prices.latest.Get("BTCUSDT"); ok || len(api.feeds) != 0 {
		t.Errorf("a price is kept: %v, %d streams", ok, len(api.feeds))
	}
}

// Only a complete top of a book is a quote. Anything else leaves it to the list.
func TestHearPrices(t *testing.T) {
	now := time.Now()
	said := func(change ...string) string {
		s := `{"topic":"orderbook.1.BTCUSDT","type":"snapshot","ts":` + ms(now) + `,"data":{"s":"BTCUSDT","b":[["5","1"]],"a":[["6","2"]],"u":1,"seq":1},"cts":1}`
		for i := 0; i+1 < len(change); i += 2 {
			if !strings.Contains(s, change[i]) {
				t.Fatalf("%s is not in the message", change[i])
			}
			s = strings.Replace(s, change[i], change[i+1], 1)
		}
		return s
	}
	for name, c := range map[string]struct {
		message   string
		ok, fails bool
	}{
		"complete":       {said(), true, false},
		"no bid":         {said(`[["5","1"]]`, `[]`), false, false},
		"no ask":         {said(`[["6","2"]]`, `[]`), false, false},
		"no volume":      {said(`"5","1"`, `"5","0"`), false, false},
		"zero":           {said(`"5","1"`, `"0","1"`), false, false},
		"not a number":   {said(`"5"`, `"x"`), false, false},
		"short":          {said(`"5","1"`, `"5"`), false, false},
		"crossed":        {said(`"5"`, `"7"`), false, false},
		"a change only":  {said("snapshot", "delta"), false, false},
		"another symbol": {said(`"s":"BTCUSDT"`, `"s":"ETHUSDT"`), false, false},
		"no time":        {said(ms(now), "0"), false, false},
		"old":            {said(ms(now), ms(now.Add(-time.Minute))), false, false},
		"not wanted":     {said("orderbook.1.BTCUSDT", "orderbook.1.ETHUSDT", `"s":"BTCUSDT"`, `"s":"ETHUSDT"`), true, false},
		"an answer":      {`{"success":false,"ret_msg":"no","op":"subscribe"}`, true, false},
		"garbage":        {`{`, false, true},
	} {
		// Each one comes through a real stream: a Latest takes nothing without one.
		t.Run(name, func(t *testing.T) {
			p := newPriceFeed(time.Now, func(q connector.Quote, _ string) connector.Quote { return q })
			p.want([]connector.Quote{{Symbol: "BTCUSDT"}})
			done := make(chan error, 9)
			srv := testkit.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := websocket.Accept(w, r, nil)
				if err != nil {
					return
				}
				defer func() { _ = conn.CloseNow() }()
				for _, m := range []string{said(), c.message} {
					_ = conn.Write(context.Background(), websocket.MessageText, []byte(m))
				}
				<-conn.CloseRead(context.Background()).Done()
			}))
			api := &client{prices: p, streamHTTP: &http.Client{Transport: srv.Transport()}}
			s := api.start(streamOf(p, done))
			defer s.Close()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := <-done; (err != nil) != c.fails {
				t.Errorf("%v", err)
			}
			if c.fails { // the connection ends, and every quote with it
				eventually(t, "the end of the quote", func() bool { _, ok := p.latest.Get("BTCUSDT"); return !ok })
			}
			q, ok := p.latest.Get("BTCUSDT")
			if ok != c.ok || ok && (q.Bid.String() != "5" || q.Ask.String() != "6" || q.Time.UnixMilli() != now.UnixMilli()) {
				t.Errorf("%+v, %v", q, ok)
			}
			if _, ok := p.latest.Get("ETHUSDT"); ok {
				t.Error("a symbol that nobody wants is kept")
			}
		})
	}
}

func streamOf(p *priceFeed, done chan<- error) stream.Config {
	return stream.Config{URL: prices, Name: "prices", Memory: []stream.Memory{p.latest}, Message: func(b []byte) error {
		err := p.hear(b)
		done <- err
		return err
	}}
}

// The time of a quote is the last change of its top, whoever told of it.
func TestChanged(t *testing.T) {
	c := New(nil)
	start := time.Now()
	type step struct {
		from, bid string
		at, want  int
	}
	for name, steps := range map[string][]step{
		"stands still":             {{"list", "1", 1, 1}, {"stream", "1", 2, 1}, {"stream", "1", 3, 1}, {"list", "1", 4, 1}},
		"moves":                    {{"list", "1", 1, 1}, {"stream", "2", 2, 2}, {"stream", "3", 3, 3}, {"stream", "3", 4, 3}},
		"there and back":           {{"list", "1", 1, 1}, {"stream", "2", 2, 2}, {"stream", "1", 3, 3}},
		"two that stand apart":     {{"list", "1", 1, 1}, {"stream", "2", 2, 2}, {"list", "1", 3, 2}, {"stream", "2", 4, 2}, {"list", "1", 5, 2}, {"stream", "2", 6, 2}, {"list", "1", 7, 2}},
		"changed while it was off": {{"stream", "1", 1, 1}, {"list", "2", 2, 2}, {"list", "2", 3, 2}, {"stream", "2", 4, 2}},
		"missed by the list":       {{"list", "1", 1, 1}, {"stream", "2", 2, 2}, {"stream", "1", 3, 3}, {"list", "1", 4, 3}},
		"back after a long time":   {{"list", "1", 1, 1}, {"stream", "2", 50, 50}, {"stream", "3", 60, 60}, {"list", "1", 61, 60}, {"list", "1", 62, 60}},
		"our clock was ahead":      {{"list", "1", 5, 5}, {"list", "1", 4, 4}, {"list", "1", 6, 4}},
	} {
		for i, s := range steps {
			d := connector.MustDecimal(s.bid)
			q := connector.Quote{Symbol: name, Bid: d, Ask: d, Time: start.Add(time.Duration(s.at) * time.Second)}
			if s.from == "list" {
				q = c.listed(q, "1 1")
			} else {
				q = c.streamed(q, "1 1")
			}
			if got := int(q.Time.Sub(start) / time.Second); got != s.want {
				t.Errorf("%s, step %d: %d, want %d", name, i, got, s.want)
			}
		}
	}
	if volumes("1.50", "200") != volumes("1.5", "200.0") || volumes("20", "1") == volumes("2", "1") {
		t.Error("volumes are not compared as numbers")
	}
}
