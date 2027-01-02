package venue

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connector-go/connector/stream"
)

// Bybit's private stream tells of an order and its executions when they happen.
// Its lists show them later, on a demo account by seconds. The stream only
// makes an answer come sooner: nothing depends on it, and while it is down
// everything is read from the lists.
// https://bybit-exchange.github.io/docs/v5/ws/connect

// streams are the addresses of the private stream. Both are in connector.yaml.
var streams = map[string]string{
	live: "wss://stream.bybit.com/v5/private",
	demo: "wss://stream-demo.bybit.com/v5/private",
}

const (
	pingEvery = 20 * time.Second // what Bybit asks for
	silence   = 50 * time.Second // no answer to two pings: the connection is dead
	// loginFor is how long a login of the stream is good after it is signed.
	loginFor = 10 * time.Second
)

// What ends a stream, for the log.
const (
	errTopics = stream.Reason("Bybit refused the topics")
	errBroken = stream.Reason("the connection ended")
)

var ping = stream.Ping{Every: pingEvery, Message: []byte(`{"op":"ping"}`)}

// listen opens the streams of this login, until end.
func (c *client) listen() {
	c.prices.use(c.start(
		stream.Config{URL: prices, Name: "prices", Open: c.prices.open, Message: c.prices.hear, Memory: []stream.Memory{c.prices.latest}}))
	c.start(
		stream.Config{URL: streams[c.base], Name: "orders", Open: c.signIn, Message: func(data []byte) error {
			_, err := c.fills.hear(data, c.now())
			return err
		}})
}

// start opens one stream, or returns nil when this login has ended.
func (c *client) start(s stream.Config) *stream.Stream {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return nil
	}
	s.Ping, s.Silence, s.HTTPClient = ping, silence, c.streamHTTP
	feed, err := stream.Start(s)
	if err != nil { // only a fault in the code of listen
		log.Printf("the stream of %s cannot start: %v", s.Name, err)
		return nil
	}
	c.feeds = append(c.feeds, feed)
	return feed
}

// signIn signs in and asks for the topics of the private stream.
func (c *client) signIn(ctx context.Context, conn *stream.Conn) error {
	expires := strconv.FormatInt(c.now().Add(loginFor).UnixMilli(), 10)
	mac := hmac.New(sha256.New, c.secret.Bytes())
	_, _ = io.WriteString(mac, "GET/realtime"+expires)
	if err := tell(ctx, conn.Send, "auth", c.key.Reveal(), json.Number(expires), hex.EncodeToString(mac.Sum(nil))); err != nil {
		return errBroken
	}
	for {
		data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		var a struct {
			Op      string
			Success *bool
		}
		if json.Unmarshal(data, &a) != nil || a.Op != "auth" {
			continue
		}
		if a.Success == nil || !*a.Success {
			return stream.ErrRefused
		}
		break
	}
	if err := tell(ctx, conn.Send, "subscribe", "order", "execution"); err != nil {
		return errBroken
	}
	for {
		data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		if ready, err := c.fills.hear(data, c.now()); err != nil || ready {
			return err
		}
	}
}

// tell sends a command of Bybit's.
func tell(ctx context.Context, send func(context.Context, []byte) error, op string, args ...any) error {
	b, err := json.Marshal(struct {
		Op   string `json:"op"`
		Args []any  `json:"args,omitempty"`
	}{op, args})
	if err != nil {
		return err
	}
	return send(ctx, b)
}

// hear keeps what a message of the stream says about orders with a reference. It
// reports when Bybit confirms the topics, and an error when it refuses them.
// What cannot be read is left to the lists.
func (m *fillMemory) hear(data []byte, now time.Time) (ready bool, err error) {
	var head struct {
		Topic, Op string
		Success   *bool
		Data      json.RawMessage
	}
	if json.Unmarshal(data, &head) != nil {
		return false, nil
	}
	if head.Op == "subscribe" && head.Success != nil {
		if !*head.Success {
			return false, errTopics
		}
		return true, nil
	}
	var refs []string
	switch head.Topic {
	case "execution":
		var list []struct {
			Category string
			fill
		}
		if json.Unmarshal(head.Data, &list) != nil {
			return false, nil
		}
		m.mu.Lock()
		for _, x := range list {
			if x.Category != "linear" || x.OrderLinkID == "" || x.OrderID == "" || x.Symbol == "" || !x.OrderQty.set || !x.LeavesQty.set {
				continue
			}
			if _, err := executions([]fill{x.fill}, x.OrderID); err != nil {
				continue
			}
			x.heard = true
			m.keep(x.OrderLinkID, x.fill, now.Add(-fillsFor))
			refs = append(refs, x.OrderLinkID)
		}
		m.forget(now.Add(-fillsFor))
		m.mu.Unlock()
	case "order":
		var list []struct {
			Category string
			order
		}
		if json.Unmarshal(head.Data, &list) != nil {
			return false, nil
		}
		m.mu.Lock()
		for _, o := range list {
			state, known := states[o.OrderStatus]
			if o.Category != "linear" || o.OrderLinkID == "" || o.OrderID == "" || !o.CumExecQty.set || !known || state == connector.StateWorking {
				continue
			}
			if m.over == nil {
				m.over = map[string]ended{}
			}
			m.over[o.OrderLinkID] = ended{o.order, now}
			refs = append(refs, o.OrderLinkID)
		}
		m.forget(now.Add(-fillsFor))
		m.mu.Unlock()
	}
	m.wake(refs)
	return false, nil
}

// ended is an order of which the stream said that it is over, and when.
type ended struct {
	order
	at time.Time
}

// await returns a channel that gets a value when the stream says something about
// the reference, until the function is called.
func (m *fillMemory) await(ref string) (<-chan struct{}, func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.waits == nil {
		m.waits = map[string]chan struct{}{}
	}
	news := make(chan struct{}, 1)
	m.waits[ref] = news
	return news, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		delete(m.waits, ref)
	}
}

func (m *fillMemory) wake(refs []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ref := range refs {
		select {
		case m.waits[ref] <- struct{}{}:
		default:
		}
	}
}

// end is the end of the order that the stream told of, or nil.
func (m *fillMemory) end(ref string) *ended {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.over[ref]; ok {
		return &e
	}
	return nil
}

// outcome is the end of an order from the stream alone: that it is over, and
// all of its executions. An order that ended without any is left to the lists.
func (m *fillMemory) outcome(ref, symbol string) (connector.Outcome, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.over[ref]
	if !ok || m.otherwise || o.Symbol != symbol || o.CumExecQty.IsZero() {
		return connector.Outcome{}, false
	}
	xs, err := executionsOf(m.seen[ref], o.OrderID, o.CumExecQty.Rat())
	if err != nil || sum(xs).Cmp(o.CumExecQty.Rat()) != 0 {
		return connector.Outcome{}, false
	}
	if states[o.OrderStatus] == connector.StateFilled {
		return connector.Filled(o.OrderID, xs, symbol), true
	}
	return connector.PartiallyFilled(o.OrderID, xs, symbol), true
}

// executionsOf are the fills of an order that has filled the volume want. What
// only the stream said is left out when there is too much with it: then the
// stream named an execution otherwise than the list does.
func executionsOf(fills []fill, orderID string, want *big.Rat) ([]connector.Execution, error) {
	xs, err := executions(fills, orderID)
	if err != nil || sum(xs).Cmp(want) <= 0 {
		return xs, err
	}
	return executions(slices.DeleteFunc(slices.Clone(fills), func(f fill) bool { return f.heard }), orderID)
}
