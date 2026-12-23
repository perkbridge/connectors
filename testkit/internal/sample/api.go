// Package sample is a small broker API and a connector to it. The connector
// passes every case of the test kit, and [Bugs] gives it the mistakes the
// cases exist for: that is how the kit is tested.
package sample

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connectors/testkit"
)

// Host is where the sample broker lives, Login its account and Secret the key
// it accepts.
const (
	Login  = "1"
	Host   = "api.sample.example"
	Secret = "sample-secret-value"
	page   = 50
	// A request's time may be this much behind the broker's clock, and ahead.
	window = 5 * time.Second
	ahead  = time.Second
)

type envelope struct {
	Code string          `json:"code"` // "" when it worked
	Data json.RawMessage `json:"data,omitempty"`
	Next string          `json:"next,omitempty"` // the next page
}

type orderBody struct {
	ID        string                `json:"id,omitempty"`
	Reference string                `json:"ref,omitempty"`
	Symbol    string                `json:"symbol,omitempty"`
	Side      connector.Side        `json:"side,omitempty"`
	Kind      connector.OrderKind   `json:"kind,omitempty"`
	TIF       connector.TimeInForce `json:"tif,omitempty"`
	Volume    connector.Decimal     `json:"volume"` // of an open order: what is still open
	Total     connector.Decimal     `json:"total"`
	Price     *connector.Decimal    `json:"price,omitempty"`
	SL        *connector.Decimal    `json:"sl,omitempty"`
	TP        *connector.Decimal    `json:"tp,omitempty"`
	Reduce    bool                  `json:"reduce,omitempty"`
	State     connector.OrderState  `json:"state,omitempty"`
	Reason    string                `json:"reason,omitempty"`
	Created   time.Time             `json:"created,omitzero"`
}

type accountBody struct {
	Balance, Equity connector.Decimal
	Time            time.Time
}

// API is the sample broker's HTTP API over b.
func API(b *testkit.Broker) http.Handler {
	mux := http.NewServeMux()
	handle := func(pattern string, f func(q url.Values, body orderBody) (any, error)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			sent, err := time.Parse(time.RFC3339Nano, r.Header.Get("X-Time"))
			if r.Header.Get("X-Key") != Secret {
				answer(w, nil, testkit.Refusal("login"))
				return
			}
			if err != nil || sent.Before(b.Now().Add(-window)) || sent.After(b.Now().Add(ahead)) {
				answer(w, nil, testkit.Refusal("time"))
				return
			}
			var body orderBody
			if r.Method == http.MethodPost {
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					answer(w, nil, testkit.Refusal("body"))
					return
				}
			}
			data, err := f(r.URL.Query(), body)
			answer(w, data, err)
		})
	}
	mux.HandleFunc("GET /time", func(w http.ResponseWriter, _ *http.Request) { answer(w, b.Now(), nil) })
	handle("GET /account", func(url.Values, orderBody) (any, error) {
		balance, equity := b.Balance()
		return accountBody{balance, equity, b.Now()}, nil
	})
	handle("GET /key", func(url.Values, orderBody) (any, error) { return b.Key(), nil })
	handle("GET /instruments", func(url.Values, orderBody) (any, error) { return b.Instruments(), nil })
	handle("GET /positions", func(url.Values, orderBody) (any, error) { return b.Positions(), nil })
	handle("GET /bars", func(q url.Values, _ orderBody) (any, error) {
		from, _ := strconv.ParseInt(q.Get("from"), 10, 64)
		to, _ := strconv.ParseInt(q.Get("to"), 10, 64)
		return b.Bars(q.Get("symbol"), connector.Timeframe(q.Get("tf")), time.UnixMilli(from), time.UnixMilli(to)), nil
	})
	handle("GET /open", func(q url.Values, _ orderBody) (any, error) {
		return paged(q, orders(b, func(o testkit.Order) bool {
			return o.State == connector.StateWorking && string(o.Kind) == q.Get("kind")
		})), nil
	})
	handle("GET /history", func(q url.Values, _ orderBody) (any, error) {
		return paged(q, orders(b, func(o testkit.Order) bool { return o.Reference == q.Get("ref") })), nil
	})
	handle("GET /fills", func(q url.Values, _ orderBody) (any, error) {
		since, _ := strconv.ParseInt(q.Get("since"), 10, 64)
		var out []testkit.Fill
		for _, f := range b.Fills() {
			if (q.Get("ref") == "" || f.Reference == q.Get("ref")) && f.Time.UnixMilli() >= since {
				out = append(out, f)
			}
		}
		return paged(q, out), nil
	})
	handle("GET /moves", func(q url.Values, _ orderBody) (any, error) { return paged(q, b.Movements()), nil })
	handle("POST /order", func(_ url.Values, o orderBody) (any, error) {
		n, err := b.Submit(testkit.Order{Reference: o.Reference, Symbol: o.Symbol, Side: o.Side, Kind: o.Kind, TIF: o.TIF, Volume: o.Volume, Price: o.Price, SL: o.SL, TP: o.TP, ReduceOnly: o.Reduce})
		return n.ID, err
	})
	handle("POST /cancel", func(_ url.Values, o orderBody) (any, error) { return nil, b.Cancel(o.ID) })
	handle("POST /amend", func(_ url.Values, o orderBody) (any, error) {
		return nil, b.Amend(o.ID, testkit.Change{Price: o.Price, SL: o.SL, TP: o.TP})
	})
	handle("POST /stops", func(_ url.Values, o orderBody) (any, error) {
		return nil, b.SetStops(o.Symbol, testkit.Change{SL: o.SL, TP: o.TP})
	})
	return mux
}

// Unclear is what the sample broker says when it does not know what became of
// a request.
func Unclear(w http.ResponseWriter, _ *http.Request) { answer(w, nil, unclear) }

const unclear = testkit.Refusal("server timeout, the result is not known")

// TooMany is the sample broker's answer to too many requests.
func TooMany(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Retry-After", "2")
	w.WriteHeader(http.StatusTooManyRequests)
}

func orders(b *testkit.Broker, keep func(testkit.Order) bool) []orderBody {
	var out []orderBody
	for _, o := range b.Orders() {
		if keep(o) {
			out = append(out, orderBody{ID: o.ID, Reference: o.Reference, Symbol: o.Symbol, Side: o.Side, Kind: o.Kind, TIF: o.TIF, Volume: o.Open(), Total: o.Volume, Price: o.Price, SL: o.SL, TP: o.TP, State: o.State, Reason: o.Reason, Created: o.Created})
		}
	}
	return out
}

type pageOf struct {
	items any
	next  string
}

func paged[T any](q url.Values, all []T) pageOf {
	from, _ := strconv.Atoi(q.Get("page"))
	from = min(from, len(all))
	to := min(from+page, len(all))
	p := pageOf{items: all[from:to]}
	if to < len(all) {
		p.next = strconv.Itoa(to)
	}
	return p
}

func answer(w http.ResponseWriter, data any, err error) {
	var e envelope
	if p, ok := data.(pageOf); ok {
		data, e.Next = p.items, p.next
	}
	if err != nil {
		e.Code = err.Error()
	} else if e.Data, err = json.Marshal(data); err != nil {
		panic(err)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(e)
}
