package venue

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connectors/testkit"
)

// fakeStream is Bybit's private stream over the fake's broker.
type fakeStream struct {
	late         time.Duration // how long after a trade it tells of it
	refuseLogin  bool
	refuseTopics bool
	noOrders     bool // tells of executions only
	noFills      bool // tells of orders only
	otherIDs     bool // names executions otherwise than the list
	silent       bool // takes the topics and then says nothing

	logins, ready atomic.Int64
	cut           atomic.Bool // ends the connections, once each
}

func (f *fake) private(w http.ResponseWriter, r *http.Request) {
	s := f.stream
	if s == nil {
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
	write := func(v any) {
		b, _ := json.Marshal(v)
		mu.Lock()
		defer mu.Unlock()
		_ = conn.Write(ctx, websocket.MessageText, b)
	}
	in := false
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var c struct {
			Op   string
			Args []any
		}
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		if d.Decode(&c) != nil {
			return
		}
		switch c.Op {
		case "ping":
			write(dict{"op": "pong", "args": []string{"1"}, "conn_id": "c"})
		case "auth":
			s.logins.Add(1)
			in = !s.refuseLogin && f.streamLogin(c.Args)
			write(dict{"success": in, "ret_msg": "the key " + testKey, "op": "auth", "conn_id": "c"})
		case "subscribe":
			ok := in && !s.refuseTopics && len(c.Args) == 2 && c.Args[0] == "order" && c.Args[1] == "execution"
			old := f.allFills()
			over := f.allOrders()
			write(dict{"success": ok, "ret_msg": "", "op": "subscribe", "conn_id": "c"})
			if ok {
				s.ready.Add(1)
				go f.tell(ctx, conn, write, old, over)
			}
		}
	}
}

func (f *fake) streamLogin(args []any) bool {
	if len(args) != 3 || args[0] != testKey {
		return false
	}
	expires, isNumber := args[1].(json.Number)
	mac := hmac.New(sha256.New, []byte(testSecret))
	_, _ = io.WriteString(mac, "GET/realtime"+expires.String())
	at, err := strconv.ParseInt(expires.String(), 10, 64)
	return isNumber && err == nil && at > f.b.Now().UnixMilli() && args[2] == hex.EncodeToString(mac.Sum(nil))
}

// tell sends what is new since the topics were asked for, as Bybit does.
func (f *fake) tell(ctx context.Context, conn *websocket.Conn, write func(any), old []testkit.Fill, was []testkit.Order) {
	s := f.stream
	told := map[string]bool{}
	for _, x := range old {
		told[x.ID] = true
	}
	ended := func(o testkit.Order) bool { return o.State != connector.StateWorking }
	for _, o := range was {
		told["o"+o.ID] = ended(o)
	}
	message := func(topic string, data any) {
		write(dict{"id": "1", "topic": topic, "creationTime": f.b.Now().UnixMilli(), "data": []any{
			dict{"category": "option", "symbol": "X", "orderLinkId": "", "execQty": "", "cumExecQty": ""}, data}})
	}
	for ctx.Err() == nil {
		if s.cut.CompareAndSwap(true, false) {
			_ = conn.CloseNow()
			return
		}
		orders := f.allOrders()
		for _, x := range f.allFills() {
			if s.silent || s.noFills || told[x.ID] || f.b.Now().Sub(x.Time) < s.late {
				continue
			}
			told[x.ID] = true
			i := slices.IndexFunc(orders, func(o testkit.Order) bool { return o.ID == x.OrderID })
			if i < 0 {
				continue
			}
			filled := new(big.Rat)
			for _, y := range f.allFills() {
				if y.OrderID == x.OrderID {
					filled.Add(filled, y.Volume.Rat())
				}
				if y.ID == x.ID {
					break
				}
			}
			id := x.ID
			if s.otherIDs {
				id = "stream-" + id
			}
			message("execution", dict{"category": "linear", "symbol": x.Symbol, "orderId": x.OrderID, "orderLinkId": x.Reference, "side": bybitSide(x.Side), "execId": id, "execType": "Trade",
				"execPrice": x.Price.String(), "execQty": x.Volume.String(), "orderQty": orders[i].Volume.String(), "leavesQty": new(big.Rat).Sub(orders[i].Volume.Rat(), filled).FloatString(8), "execTime": ms(x.Time), "seq": 4688002127, "isMaker": false})
		}
		for _, o := range orders {
			if s.silent || s.noOrders || told["o"+o.ID] || !ended(o) || f.b.Now().Sub(o.Updated) < s.late {
				continue
			}
			told["o"+o.ID] = true
			status := map[connector.OrderState]string{connector.StateFilled: "Filled", connector.StateCancelled: "Cancelled", connector.StateRejected: "Rejected"}[o.State]
			message("order", dict{"category": "linear", "symbol": o.Symbol, "orderId": o.ID, "orderLinkId": o.Reference, "side": bybitSide(o.Side), "orderStatus": status, "orderType": "Market",
				"qty": o.Volume.String(), "cumExecQty": o.Filled().String(), "price": "", "triggerPrice": "", "takeProfit": "", "stopLoss": "", "createdTime": ms(o.Created), "rejectReason": "EC_NoError"})
		}
		time.Sleep(time.Millisecond)
	}
}

func (s *fakeStream) wait(t *testing.T, n int64) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); s.ready.Load() < n; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the stream was opened %d times, want %d", s.ready.Load(), n)
		}
	}
}

// openAndClose opens a position and closes it, each confirmed by Find as the
// platform does, and returns how long the slower one took.
func openAndClose(t *testing.T, r *testkit.Rig, n int) time.Duration {
	t.Helper()
	var most time.Duration
	step := func(ref string, send func(context.Context) connector.Outcome) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		began := time.Now()
		o := send(ctx)
		if o.Status() != "filled" {
			t.Fatalf("%s: %s %s", ref, o.Status(), o.Text())
		}
		got, err := r.Connector.Find(ctx, ref, began.Add(-time.Minute))
		most = max(most, time.Since(began))
		if err != nil || len(got.Orders) != 1 || got.Orders[0].State != connector.StateFilled || len(got.Orders[0].Executions) == 0 || !slices.Equal(got.Orders[0].PositionIDs, []string{"BTCUSDT"}) {
			t.Fatalf("%s: %+v, %v", ref, got, err)
		}
	}
	step(ref(n), func(ctx context.Context) connector.Outcome { return r.Connector.Place(ctx, buy(n)) })
	step(ref(n+1), func(ctx context.Context) connector.Outcome {
		return r.Connector.Close(ctx, connector.CloseRequest{Reference: ref(n + 1), Symbol: "BTCUSDT", Side: connector.Buy, Volume: connector.MustDecimal("0.01")})
	})
	if got := len(r.Broker.Orders()); got != n+1 {
		t.Errorf("%d orders at Bybit, want %d", got, n+1)
	}
	return most
}

// With the stream an open and a close are confirmed long before the list of
// executions shows them.
func TestStreamIsQuick(t *testing.T) {
	t.Parallel()
	for name, s := range map[string]*fakeStream{"at once": {}, "a moment later": {late: 200 * time.Millisecond}, "executions only": {noOrders: true}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r, f := build(t)
			f.stream, f.late, f.slow = s, time.Hour, 30*time.Millisecond
			connect(t, r, demo)
			s.wait(t, 1)
			if took := openAndClose(t, r, 1); took > 1200*time.Millisecond {
				t.Errorf("it took %s", took)
			}
		})
	}
}

// Without the help of the stream everything works from the lists, as before.
func TestStreamFails(t *testing.T) {
	t.Parallel()
	for name, s := range map[string]*fakeStream{
		"no connection": nil, "login refused": {refuseLogin: true}, "topics refused": {refuseTopics: true},
		"says nothing": {silent: true}, "orders only": {noFills: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r, f := build(t)
			f.stream, f.late = s, time.Second
			connect(t, r, demo)
			if s != nil && !s.refuseLogin && !s.refuseTopics {
				s.wait(t, 1)
			}
			if took := openAndClose(t, r, 1); took < time.Second {
				t.Errorf("it took %s: the lists did not show the executions yet", took)
			}
			if s != nil && s.refuseLogin && s.logins.Load() != 1 {
				t.Errorf("%d logins after the first was refused", s.logins.Load())
			}
		})
	}
}

// The lists of orders can be behind the stream too. Find then looks again: what
// the stream said is no answer, and neither is what the lists still say.
func TestStreamBeforeTheLists(t *testing.T) {
	t.Parallel()
	for name, gone := range map[string]bool{"old state": false, "not there": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r, f := build(t)
			f.stream, f.late, f.lateOrders, f.lateGone = &fakeStream{}, time.Hour, 700*time.Millisecond, gone
			connect(t, r, demo)
			f.stream.wait(t, 1)
			if took := openAndClose(t, r, 1); took < 600*time.Millisecond || took > 3*time.Second {
				t.Errorf("it took %s", took)
			}
		})
	}
}

// An order that the lists never confirm is an error, not "working" or "filled".
func TestStreamNeverConfirmed(t *testing.T) {
	t.Parallel()
	for name, gone := range map[string]bool{"old state": false, "not there": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r, f := build(t)
			f.stream, f.late, f.lateOrders, f.lateGone = &fakeStream{}, time.Hour, time.Hour, gone
			connect(t, r, demo)
			f.stream.wait(t, 1)
			if o := r.Connector.Place(t.Context(), buy(1)); o.Status() != "filled" {
				t.Fatalf("%s %s", o.Status(), o.Text())
			}
			began := time.Now()
			got, err := r.Connector.Find(t.Context(), ref(1), began.Add(-time.Minute))
			if took := time.Since(began); !errors.Is(err, errMoving) || took > patienceEnded+time.Second {
				t.Errorf("%+v, %v after %s, want %v", got, err, took, errMoving)
			}
			began = time.Now()
			if _, err := r.Connector.Find(t.Context(), ref(1), began.Add(-time.Minute)); !errors.Is(err, errMoving) || time.Since(began) > patience+time.Second {
				t.Errorf("a later search: %v after %s", err, time.Since(began))
			}
		})
	}
}

// An order that ends while Find reads is in the history when the open orders did
// not have it any more, because the history is read after them. "Nothing found"
// would let the platform send it again.
func TestFindOrderThatEndsMeanwhile(t *testing.T) {
	r, f := build(t)
	connect(t, r, demo)
	price := connector.MustDecimal("50000")
	o, err := f.b.Submit(testkit.Order{Reference: ref(1), Symbol: "BTCUSDT", Side: connector.Buy, Kind: connector.Limit, TIF: connector.GTC, Volume: connector.MustDecimal("0.01"), Price: &price})
	if err != nil {
		t.Fatal(err)
	}
	f.noLately = true
	f.afterOrders = func() {
		if err := f.b.Cancel(o.ID); err != nil {
			t.Error(err)
		}
	}
	if got, err := r.Connector.Find(t.Context(), ref(1), time.Now().Add(-time.Minute)); err == nil && len(got.Orders) != 1 {
		t.Errorf("%+v: the order is missing", got)
	}
}

// A pause that Bybit asks for ends the quick search too.
func TestFindEndedStopsAtTheLimit(t *testing.T) {
	r, f := build(t)
	f.stream = &fakeStream{}
	connect(t, r, demo)
	f.stream.wait(t, 1)
	if o := r.Connector.Place(t.Context(), buy(1)); o.Status() != "filled" {
		t.Fatalf("%s %s", o.Status(), o.Text())
	}
	r.Server.Inject(testkit.Fault{Method: http.MethodGet, Times: -1, Before: func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "access too frequent")
	}})
	before := len(r.Server.Requests())
	_, err := r.Connector.Find(t.Context(), ref(1), time.Now().Add(-time.Minute))
	var limit *connector.RateLimitedError
	if n := len(r.Server.Requests()) - before; !errors.As(err, &limit) || n > 4 {
		t.Errorf("%v after %d requests", err, n)
	}
}

// The stream of a real account and of a demo one have their own addresses.
func TestStreamAddress(t *testing.T) {
	for base, host := range map[string]string{live: "stream.bybit.com", demo: "stream-demo.bybit.com"} {
		if u, err := url.Parse(streams[base]); err != nil || u.Scheme != "wss" || u.Host != host || u.Path != "/v5/private" {
			t.Errorf("%s: %s", base, streams[base])
		}
	}
}

// Only an execution from the stream can be named otherwise, and the volume of an
// order that was changed while it waited is the new one.
func TestNamedOtherwise(t *testing.T) {
	n := func(s string) num { return num{connector.MustDecimal(s), true} }
	x := func(id, qty, volume string, heard bool) fill {
		return fill{OrderID: "o", ExecID: id, ExecQty: n(qty), ExecPrice: n("5"), OrderQty: n(volume), ExecTime: millis{time.Now()}, heard: heard}
	}
	for name, c := range map[string]struct {
		fills []fill
		want  bool
	}{
		"the same":           {[]fill{x("a", "3", "3", false)}, false},
		"twice":              {[]fill{x("a", "3", "3", false), x("b", "3", "3", true)}, true},
		"made larger, list":  {[]fill{x("a", "2", "3", false), x("b", "8", "10", false)}, false},
		"made larger, heard": {[]fill{x("a", "2", "3", true), x("b", "8", "10", false)}, false},
		"a part is heard":    {[]fill{x("a", "1", "3", false), x("b", "1", "3", true)}, false},
	} {
		if got := namedOtherwise(c.fills); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}

// What the stream told is forgotten after an hour, also without any order.
func TestStreamForgets(t *testing.T) {
	var m fillMemory
	now := time.Now()
	for i := range 300 {
		at := now.Add(time.Duration(i) * time.Minute)
		r := strconv.Itoa(i)
		for _, s := range []string{
			`{"topic":"execution","data":[{"category":"linear","symbol":"BTCUSDT","orderId":"` + r + `","orderLinkId":"` + r + `","execId":"a","execQty":"1","execPrice":"5","orderQty":"1","leavesQty":"0","execTime":"` + ms(at) + `"}]}`,
			`{"topic":"order","data":[{"category":"linear","symbol":"BTCUSDT","orderId":"` + r + `","orderLinkId":"` + r + `","orderStatus":"Filled","cumExecQty":"1"}]}`,
		} {
			if _, err := m.hear([]byte(s), at); err != nil {
				t.Fatal(err)
			}
		}
	}
	if len(m.seen) > 61 || len(m.over) > 61 || len(m.seen) < 50 {
		t.Errorf("%d and %d kept", len(m.seen), len(m.over))
	}
}

// A search never counts an execution twice when the stream names it otherwise
// than the list.
func TestStreamNamesOtherwise(t *testing.T) {
	r, f := build(t)
	f.stream, f.late = &fakeStream{otherIDs: true}, 300*time.Millisecond
	connect(t, r, demo)
	f.stream.wait(t, 1)
	began := time.Now()
	if o := r.Connector.Place(t.Context(), buy(1)); o.Status() != "filled" {
		t.Fatalf("%s %s", o.Status(), o.Text())
	}
	time.Sleep(400 * time.Millisecond)
	got, err := r.Connector.Find(t.Context(), ref(1), began.Add(-time.Minute))
	if err != nil || len(got.Orders) != 1 || len(got.Orders[0].Executions) != 1 || got.Orders[0].Executions[0].ID != f.b.Fills()[0].ID {
		t.Errorf("%+v, %v, want the execution of the list", got, err)
	}
	// From then on the stream confirms nothing.
	began = time.Now()
	o := r.Connector.Place(t.Context(), buy(2))
	if took := time.Since(began); o.Status() != "filled" || took < 250*time.Millisecond {
		t.Fatalf("%s %s after %s", o.Status(), o.Text(), took)
	}
	if got, err := r.Connector.Find(t.Context(), ref(2), began.Add(-time.Minute)); err != nil || len(got.Orders) != 1 || got.Orders[0].Executions[0].ID != f.b.Fills()[1].ID {
		t.Errorf("%+v, %v, want the execution of the list", got, err)
	}
}

// A stream that breaks is opened again, and a new login or the end closes it.
func TestStreamComesBack(t *testing.T) {
	t.Parallel()
	r, f := build(t)
	f.stream, f.late = &fakeStream{}, time.Hour
	connect(t, r, demo)
	f.stream.wait(t, 1)
	f.stream.cut.Store(true)
	f.stream.wait(t, 2)
	if took := openAndClose(t, r, 1); took > 1200*time.Millisecond {
		t.Errorf("it took %s", took)
	}
	if err := r.Connector.Disconnect(t.Context()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)
	if n := f.stream.ready.Load(); n != 2 {
		t.Errorf("the stream was opened %d times", n)
	}
}

// What the stream says counts only when it is complete and about the order.
func TestHear(t *testing.T) {
	now := time.Now()
	at := ms(now)
	fillOf := func(more string) string {
		return `{"topic":"execution","data":[{"category":"linear","symbol":"BTCUSDT","orderId":"o","orderLinkId":"r","execId":"a","execQty":"1","execPrice":"5","orderQty":"2","leavesQty":"1","execTime":"` + at + `"` + more + `}]}`
	}
	orderOf := func(status, filled, more string) string {
		return `{"topic":"order","data":[{"category":"linear","symbol":"BTCUSDT","orderId":"o","orderLinkId":"r","orderStatus":"` + status + `","cumExecQty":"` + filled + `"` + more + `}]}`
	}
	for name, c := range map[string]struct {
		said []string
		want string
	}{
		"filled":             {[]string{fillOf(""), orderOf("Filled", "1", "")}, "filled"},
		"the order first":    {[]string{orderOf("Filled", "1", ""), fillOf("")}, "filled"},
		"ended with a part":  {[]string{fillOf(""), orderOf("PartiallyFilledCanceled", "1", "")}, "partially_filled"},
		"twice":              {[]string{fillOf(""), fillOf(""), orderOf("Filled", "1", "")}, "filled"},
		"one is missing":     {[]string{fillOf(""), orderOf("Filled", "2", "")}, ""},
		"still working":      {[]string{fillOf(""), orderOf("PartiallyFilled", "1", "")}, ""},
		"unknown state":      {[]string{fillOf(""), orderOf("New thing", "1", "")}, ""},
		"no fill":            {[]string{orderOf("Cancelled", "0", "")}, ""},
		"another market":     {[]string{fillOf(""), orderOf("Filled", "1", `,"category":"spot"`)}, ""},
		"another reference":  {[]string{fillOf(`,"orderLinkId":"x"`), orderOf("Filled", "1", "")}, ""},
		"another order":      {[]string{fillOf(`,"orderId":"x"`), orderOf("Filled", "1", "")}, ""},
		"another instrument": {[]string{fillOf(""), orderOf("Filled", "1", `,"symbol":"ETHUSDT"`)}, ""},
		"no price":           {[]string{fillOf(`,"execPrice":""`), orderOf("Filled", "1", "")}, ""},
		"no time":            {[]string{fillOf(`,"execTime":""`), orderOf("Filled", "1", "")}, ""},
		"not readable":       {[]string{"{", fillOf(`,"execQty":"x"`), `{"topic":"order","data":7}`, orderOf("Filled", "1", "")}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			var m fillMemory
			for _, s := range c.said {
				if _, err := m.hear([]byte(s), now); err != nil {
					t.Fatal(err)
				}
			}
			o, ok := m.outcome("r", "BTCUSDT")
			if got := string(o.Status()); ok != (c.want != "") || ok && got != c.want {
				t.Errorf("%s, %v, want %q", got, ok, c.want)
			}
		})
	}
}

// The log says that the stream is off, once, and never a part of the login.
func TestStreamLog(t *testing.T) {
	var mu sync.Mutex
	var b bytes.Buffer
	log.SetOutput(writer(func(p []byte) (int, error) { mu.Lock(); defer mu.Unlock(); return b.Write(p) }))
	t.Cleanup(func() { log.SetOutput(io.Discard) })
	r, f := build(t)
	f.stream = &fakeStream{refuseLogin: true}
	connect(t, r, demo)
	said := func() string { mu.Lock(); defer mu.Unlock(); return b.String() }
	for end := time.Now().Add(5 * time.Second); !strings.Contains(said(), "refused the login") && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
	}
	s := said()
	if strings.Count(s, `"orders"`) != 1 || !strings.Contains(s, "refused the login") || strings.Contains(s, testKey) || strings.Contains(s, testSecret) || strings.Contains(s, testUID) {
		t.Errorf("the log: %s", s)
	}
}

type writer func([]byte) (int, error)

func (w writer) Write(p []byte) (int, error) { return w(p) }

// The log that a refresh read is still good after a change of stops, which writes
// nothing into it, and not after an order.
func TestLogAfterChange(t *testing.T) {
	r, _ := build(t)
	connect(t, r, demo)
	reads := func(change func()) int {
		t.Helper()
		if _, err := r.Connector.Account(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Connector.Positions(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Connector.Deals(t.Context(), time.Now().Add(-time.Minute), ""); err != nil {
			t.Fatal(err)
		}
		change()
		before := r.Server.Count(http.MethodGet, "/v5/account/transaction-log")
		if _, err := r.Connector.Deals(t.Context(), time.Now().Add(-time.Minute), ""); err != nil {
			t.Fatal(err)
		}
		return r.Server.Count(http.MethodGet, "/v5/account/transaction-log") - before
	}
	if n := reads(func() { r.Connector.Place(t.Context(), buy(1)) }); n == 0 {
		t.Error("the log of before an order was used after it")
	}
	sl := connector.MustDecimal("50000")
	if n := reads(func() {
		r.Connector.(connector.Modifier).Modify(t.Context(), connector.ModifyRequest{Reference: "m", TargetKind: connector.TargetPosition, TargetID: "BTCUSDT", SL: &sl})
	}); n != 0 {
		t.Errorf("%d more reads of the log after a change of stops", n)
	}
}
