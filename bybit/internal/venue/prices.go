package venue

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connector-go/connector/stream"
)

// Bybit's public stream sends the top of the order book of a symbol whenever it
// changes, and again after three seconds without a change. A quote comes from it
// while it speaks of the symbol, and from the list otherwise.
// https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook

// prices is the address for real accounts and for Demo Trading, which has the
// prices of the real market. It is in connector.yaml.
const prices = "wss://stream.bybit.com/v5/public/linear"

const (
	topTopic = "orderbook.1."
	// priceAge is how long a quote counts after the stream last spoke of its
	// symbol: longer than Bybit's three seconds, and shorter than the five after
	// which the platform takes no price for an order.
	priceAge = 4 * time.Second
	// wantedFor is how long a symbol stays on the stream that nobody asks for.
	wantedFor = 10 * time.Minute
	// askAgain is when a topic is asked for again about which nothing comes.
	askAgain = 10 * time.Second
	// maxWanted is the most symbols on the stream; the others come from the list.
	maxWanted = 50
)

// priceFeed has the quotes of the symbols that somebody asks for.
type priceFeed struct {
	latest  *stream.Latest[string, connector.Quote]
	changed func(q connector.Quote, book string) connector.Quote

	mu     sync.Mutex
	feed   *stream.Stream // nil until it is started
	wanted map[string]*wanted
	left   map[string]time.Time // when Bybit was last asked to end a topic
}

type wanted struct {
	asked time.Time // when somebody last asked for the quote
	sent  time.Time // when Bybit was last asked for the topic
}

func newPriceFeed(now func() time.Time, changed func(connector.Quote, string) connector.Quote) *priceFeed {
	return &priceFeed{latest: stream.NewLatest[string, connector.Quote](priceAge, now), changed: changed, wanted: map[string]*wanted{}, left: map[string]time.Time{}}
}

func (p *priceFeed) use(s *stream.Stream) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.feed = s
}

// quotes returns the quotes that the stream knows, and the other symbols.
func (p *priceFeed) quotes(symbols []string) (known []connector.Quote, rest []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range symbols {
		if w := p.wanted[s]; w != nil {
			w.asked = time.Now()
		}
		if q, ok := p.latest.Get(s); ok {
			known = append(known, q)
		} else {
			rest = append(rest, s)
		}
	}
	return known, rest
}

// want puts symbols on the stream that the list knows and the stream does not.
func (p *priceFeed) want(quotes []connector.Quote) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	var topics []string
	for _, q := range quotes {
		w := p.wanted[q.Symbol]
		if w == nil {
			p.forget(now)
			if len(p.wanted) >= maxWanted {
				continue
			}
			w = &wanted{}
			p.wanted[q.Symbol] = w
			delete(p.left, q.Symbol)
		}
		w.asked = now
		if now.Sub(w.sent) >= askAgain {
			w.sent = now
			topics = append(topics, q.Symbol)
		}
	}
	if feed := p.feed; feed != nil && len(topics) > 0 {
		go func() { // the caller has its quotes already
			for i, s := range topics {
				if subscribe(context.Background(), feed.Send, s) != nil {
					// The stream is down. open asks for all of them, but it may be past
					// that already: the next call for the quote asks again.
					p.unsent(topics[i:])
					return
				}
			}
		}()
	}
}

func (p *priceFeed) unsent(symbols []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range symbols {
		if w := p.wanted[s]; w != nil {
			w.sent = time.Time{}
		}
	}
}

// forget leaves out what nobody asked for lately. The caller holds p.mu.
func (p *priceFeed) forget(now time.Time) {
	for s, w := range p.wanted {
		if now.Sub(w.asked) > wantedFor {
			delete(p.wanted, s)
		}
	}
}

// subscribe asks for one symbol: Bybit refuses a request as a whole when it does
// not know one of its topics. Nobody waits for the answer, the quotes come from
// the list until the stream speaks of the symbol.
func subscribe(ctx context.Context, send func(context.Context, []byte) error, symbol string) error {
	return tell(ctx, send, "subscribe", topTopic+symbol)
}

// open asks for every symbol that is wanted.
func (p *priceFeed) open(ctx context.Context, conn *stream.Conn) error {
	p.mu.Lock()
	now := time.Now()
	p.forget(now)
	clear(p.left)
	var topics []string
	for s, w := range p.wanted {
		w.sent = now
		topics = append(topics, s)
	}
	p.mu.Unlock()
	for _, s := range topics {
		if err := subscribe(ctx, conn.Send, s); err != nil {
			return errBroken
		}
	}
	return nil
}

// hear keeps the top of an order book. What is no complete one is left to the
// list.
func (p *priceFeed) hear(data []byte) error {
	var m struct {
		Topic, Type string
		TS          millis
		Data        struct {
			S    string
			B, A [][]string
		}
	}
	if json.Unmarshal(data, &m) != nil {
		return stream.Reason("a message could not be read")
	}
	symbol, ok := strings.CutPrefix(m.Topic, topTopic)
	if !ok { // the answer to a ping or to a topic
		return nil
	}
	leave, wanted := p.still(symbol)
	if leave != nil {
		_ = tell(context.Background(), leave.Send, "unsubscribe", m.Topic)
	}
	if !wanted {
		p.latest.Delete(symbol)
		return nil
	}
	bid, bids := level(m.Data.B)
	ask, asks := level(m.Data.A)
	if m.Type != "snapshot" || m.Data.S != symbol || m.TS.IsZero() || !bids || !asks || ask.Cmp(bid.Decimal) < 0 {
		p.latest.Delete(symbol)
		return nil
	}
	q := connector.Quote{Symbol: symbol, Bid: bid.Decimal, Ask: ask.Decimal, Time: m.TS.Time, DataQuality: connector.Fresh}
	p.latest.Put(symbol, p.changed(q, volumes(m.Data.B[0][1], m.Data.A[0][1])), m.TS.Time)
	return nil
}

// still says whether somebody wants the symbol, and returns the stream when it
// has to be told that nobody does: not for each message that is still on the way.
func (p *priceFeed) still(symbol string) (leave *stream.Stream, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if w := p.wanted[symbol]; w != nil && now.Sub(w.asked) <= wantedFor {
		return nil, true
	}
	delete(p.wanted, symbol)
	if now.Sub(p.left[symbol]) < askAgain {
		return nil, false
	}
	p.left[symbol] = now
	return p.feed, false
}

// level is the price of the best level, which has a volume.
func level(side [][]string) (price num, ok bool) {
	if len(side) != 1 || len(side[0]) != 2 {
		return num{}, false
	}
	var volume num
	if price.UnmarshalJSON([]byte(side[0][0])) != nil || volume.UnmarshalJSON([]byte(side[0][1])) != nil {
		return num{}, false
	}
	return price, price.price() != nil && volume.price() != nil
}
