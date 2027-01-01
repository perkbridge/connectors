package venue

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/coder/websocket"

	"github.com/perkbridge/connector-go/connector"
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
	pingEvery  = 20 * time.Second // what Bybit asks for
	silence    = 50 * time.Second // no answer to two pings: the connection is dead
	streamWait = 10 * time.Second // for the connection, the login and the topics
	// Bybit shuts out an address that connects too often.
	againFirst, againMost = time.Second, time.Minute
	// againRefused is the pause after Bybit refused the login of the stream.
	againRefused = 10 * time.Minute
	maxMessage   = 4 << 20
)

var (
	errStreamLogin  = errors.New("Bybit refused the login of the stream")
	errStreamTopics = errors.New("Bybit refused the topics of the stream")
	errBroken       = errors.New("the connection ended")
)

// listen keeps the stream of one login open until ctx ends. The log says when it
// starts and stops working, not every try.
func (c *client) listen(ctx context.Context) {
	said := false
	on := func() {
		said = false
		log.Print("Bybit's live stream of orders is on")
	}
	for pause := againFirst; ; pause = min(2*pause, againMost) {
		began := time.Now()
		err := c.stream(ctx, on)
		if time.Since(began) > againMost {
			pause = againFirst
		}
		if errors.Is(err, errStreamLogin) {
			pause = againRefused
		}
		if ctx.Err() == nil && !said {
			said = true
			log.Printf("Bybit's live stream of orders is off, fills are read from Bybit's lists until it is back: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
	}
}

// stream opens the stream, calls on and reads until it breaks. Its errors go to
// the log: nothing that Bybit wrote is in them, it could repeat a part of the login.
func (c *client) stream(ctx context.Context, on func()) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	start, started := context.WithTimeout(ctx, streamWait)
	defer started()
	conn, res, err := websocket.Dial(start, streams[c.base], &websocket.DialOptions{HTTPClient: c.http})
	if err != nil {
		if res != nil && res.Body != nil {
			_ = res.Body.Close()
			return fmt.Errorf("no connection (HTTP %d)", res.StatusCode)
		}
		return fmt.Errorf("no connection: %w", err) // before the login is sent
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(maxMessage)

	expires := strconv.FormatInt(c.now().Add(streamWait).UnixMilli(), 10)
	mac := hmac.New(sha256.New, c.secret.Bytes())
	_, _ = io.WriteString(mac, "GET/realtime"+expires)
	if err := command(start, conn, "auth", c.key.Reveal(), json.Number(expires), hex.EncodeToString(mac.Sum(nil))); err != nil {
		if errors.Is(err, errRefused) {
			return errStreamLogin
		}
		return errBroken
	}
	if err := tell(start, conn, "subscribe", "order", "execution"); err != nil {
		return errBroken
	}

	go func() {
		defer cancel() // ends the read below
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(pingEvery):
			}
			if tell(ctx, conn, "ping") != nil {
				return
			}
		}
	}()
	for {
		read, done := context.WithTimeout(ctx, silence)
		_, data, err := conn.Read(read)
		done()
		if err != nil {
			return errBroken
		}
		switch ready, err := c.fills.hear(data, c.now()); {
		case err != nil:
			return err
		case ready:
			on()
		}
	}
}

func tell(ctx context.Context, conn *websocket.Conn, op string, args ...any) error {
	b, err := json.Marshal(struct {
		Op   string `json:"op"`
		Args []any  `json:"args,omitempty"`
	}{op, args})
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, b)
}

var errRefused = errors.New("refused")

// command sends a command and waits for the answer to it.
func command(ctx context.Context, conn *websocket.Conn, op string, args ...any) error {
	if err := tell(ctx, conn, op, args...); err != nil {
		return err
	}
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		var a struct {
			Op      string
			Success *bool
		}
		if json.Unmarshal(data, &a) != nil || a.Op != op {
			continue
		}
		if a.Success == nil || !*a.Success {
			return fmt.Errorf("%s: %w", op, errRefused)
		}
		return nil
	}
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
			return false, errStreamTopics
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
func (m *fillMemory) end(ref string) *order {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.over[ref]; ok {
		return &e.order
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
