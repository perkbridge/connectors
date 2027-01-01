package venue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

const (
	// kept is how far back the log is read. Bybit keeps two years and refuses
	// what is older; a day less, because a long read takes its time.
	kept = (2*365 - 1) * 24 * time.Hour
	// late is how far back every refresh reads again: Bybit may write a line
	// some time after the trade.
	late = 30 * time.Minute
	// later is for a line that shows even after that, as Bybit warns for hours of
	// extreme volatility: this much is read again every lookBack, a page with each
	// refresh.
	later    = 24 * time.Hour
	lookBack = 10 * time.Minute
	// memory is how much of the log stays here when nobody asks for more.
	memory = 70 * 24 * time.Hour
	// rules is how far back the risk rules can ask: this month, with some room.
	// What they ask for never starts later than they asked.
	rules = 35 * 24 * time.Hour
	// deepFor is how long all of it stays after somebody asked for more.
	deepFor = time.Hour
	// fillWait is how long a call waits for a long part of the log. Everything
	// else of the platform waits behind the call.
	fillWait = time.Second
	// fillLimit is how long one step of such a part may take.
	fillLimit = 10 * time.Second
	// step is how many pages one step reads: few, so that a slow connection too
	// gets some of them within the two seconds that the platform waits.
	step = 4
)

// entry is a line of the transaction log: a trade with what it earned, funding,
// a transfer, or anything else that changed the balance. ID is not unique:
// funding and a trade can have the same one.
type entry struct {
	ID, Symbol, Category, Side, Type, Currency, TradeID, OrderID, OrderLinkID string
	Qty, Size, TradePrice, Fee, CashFlow, Change                              num
	TransactionTime                                                           millis
}

// trade says that e is an execution in a USDT contract; the others are balance
// operations.
func (e entry) trade() bool {
	return e.Category == "linear" && slices.Contains([]string{"TRADE", "LIQUIDATION", "ADL"}, e.Type)
}

// order puts lines in an order that does not depend on how they were read.
func (e entry) order(o entry) int {
	return cmp.Or(e.TransactionTime.Compare(o.TransactionTime.Time), cmp.Compare(e.TradeID, o.TradeID), cmp.Compare(e.ID, o.ID), cmp.Compare(e.Type, o.Type), cmp.Compare(e.Size.String(), o.Size.String()))
}

// ledger is the part of the USDT transaction log that was read, without a gap
// from its start to its end. What a trade earned stands only there, and the
// platform asks for a month of it every few seconds: a refresh reads the new
// lines only, and a first read that runs out of time goes on where it stopped.
type ledger struct {
	busy     chan struct{} // holds one token
	from, to time.Time
	lines    []entry
	// again is where reading the last day again has come, going back; zero when
	// it is done. checked is when it last began.
	again, checked time.Time
	// filling says that [ledger.fill] runs, deep is when the whole log was last
	// asked for. pause is when it may start again after a rate limit, and stop
	// ends it with the session.
	filling     bool
	deep, pause time.Time
	// floor is where the log starts when Bybit refused what is older than that
	// (at refused). why is the error that ended the last fill.
	floor, refused time.Time
	why            error
	life           context.Context
	stop           context.CancelFunc
}

// errReading is the answer while a long part of the log is being read.
var errReading = errors.New("the older transactions are being read from Bybit: ask again in some seconds")

func newLedger() *ledger {
	l := &ledger{busy: make(chan struct{}, 1)}
	l.life, l.stop = context.WithCancel(context.Background())
	l.busy <- struct{}{}
	return l
}

// read returns the lines since a time, oldest first. They are at most as old as
// fresh says. With again, a part of the last day may be read once more. The
// caller must not change the lines. The time is where the log starts when
// Bybit refused what is older, and zero otherwise. It returns errReading when they go back too
// far to wait for.
func (l *ledger) read(ctx context.Context, api *client, since time.Time, fresh time.Duration, again bool) ([]entry, time.Time, error) {
	for start := time.Now(); ; {
		lines, floor, err := l.readOnce(ctx, api, since, fresh, again)
		if !errors.Is(err, errReading) || time.Since(start) > fillWait {
			return lines, floor, err
		}
		fresh, again = 2*fillWait, false
		select {
		case <-ctx.Done():
			return nil, time.Time{}, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// fill reads the log back to since, a few weeks at the same time, while other
// calls use what is there. It stops at an error; the next call goes on there.
func (l *ledger) fill(api *client, from, since time.Time) {
	type part struct {
		lines []entry
		from  time.Time
	}
	for from.After(since) {
		ctx, cancel := context.WithTimeout(l.life, fillLimit)
		// Few at the same time, so that the other requests have room.
		var parts []*answer[part]
		var wants []time.Time // where each of them starts, when it is whole
		for next := from.Add(-time.Millisecond); len(parts) < 2 && !next.Before(since); {
			to := next
			parts = append(parts, ask(nil, func() (part, error) {
				lines, first, err := newest(ctx, api, since, to, 5*step) // a full week goes on from there
				return part{lines, first}, err
			}))
			want := to.Add(-week)
			if want.Before(since) {
				want = since
			}
			wants, next = append(wants, want), want.Add(-time.Millisecond)
		}
		got := from
		var lines []entry
		var limit *connector.RateLimitedError
		var why error
		for i, a := range parts {
			p, err := a.wait(ctx)
			if err != nil {
				errors.As(err, &limit)
				why = err
				break
			}
			lines, got = append(slices.Clip(p.lines), lines...), p.from
			if !p.from.Equal(wants[i]) {
				break // the next part does not follow this one
			}
		}
		cancel()
		<-l.busy
		if limit != nil {
			l.pause = time.Now().Add(limit.RetryAfter)
		}
		gone := !l.from.Equal(from) // another read went on there, or the log began anew
		stop := gone || got.Equal(from) || limit != nil
		if l.why = why; !gone {
			l.lines, l.from = append(lines, l.lines...), got
			if tooOld(why) && got.Before(api.now().Add(-rules)) {
				l.floor, l.refused, stop = got, time.Now(), true
			}
		}
		if stop || !got.After(since) {
			l.filling = false
			l.busy <- struct{}{}
			return
		}
		l.busy <- struct{}{}
		from = got
	}
}

func (l *ledger) readOnce(ctx context.Context, api *client, since time.Time, fresh time.Duration, again bool) ([]entry, time.Time, error) {
	select {
	case <-ctx.Done():
		return nil, time.Time{}, ctx.Err()
	case <-l.busy:
	}
	defer func() { l.busy <- struct{}{} }()
	since = time.UnixMilli(since.UnixMilli())
	now := time.UnixMilli(api.now().UnixMilli())
	// The first read, or like one: go back step by step. Also when the clock was
	// ahead and is right now.
	if now.Sub(l.to) > time.Hour || l.to.After(now.Add(time.Second)) || l.from.After(now) {
		l.from, l.to, l.lines = now.Add(-time.Second), time.Time{}, nil
		l.again, l.checked = time.Time{}, now
	}
	if fresh == 0 || now.Sub(l.to) > fresh {
		start := l.to.Add(-late)
		if start.Before(l.from) {
			start = l.from
		}
		var news []entry
		// A second more, because our idea of Bybit's clock is not exact.
		for end := now.Add(time.Second); !end.Before(start); {
			some, first, err := newest(ctx, api, start, end, step)
			if err != nil {
				return nil, l.floor, err
			}
			news, end = append(some, news...), first.Add(-time.Millisecond)
		}
		// An answer can have shown that our clock was ahead.
		if right := time.UnixMilli(api.now().UnixMilli()); right.Before(now) {
			now = right
		}
		i := l.index(start)
		l.lines, l.to = merge(l.lines[:i:i], l.lines[i:], news), now
		if again {
			l.readAgain(ctx, api, now)
		}
	}
	if time.Since(l.refused) > deepFor {
		l.floor = time.Time{} // ask again: it can have been something else
	}
	if since.Before(l.floor) {
		since = l.floor
	}
	// Only for a history that the rules never ask for: an error here would keep
	// the evidence of this month from them.
	if now.Sub(since) > memory && (l.from.Sub(since) > memory || l.filling && l.from.After(since)) {
		l.deep = time.Now()
		if !l.filling && time.Now().After(l.pause) {
			l.filling = true
			go l.fill(api, l.from, since)
		}
		if l.why != nil {
			return nil, l.floor, fmt.Errorf("%w (the last try ended: %v)", errReading, l.why)
		}
		return nil, l.floor, errReading
	}
	if now.Sub(since) > memory {
		l.deep = time.Now()
	}
	for l.from.After(since) {
		some, first, err := newest(ctx, api, since, l.from.Add(-time.Millisecond), step)
		if tooOld(err) && l.from.Before(now.Add(-rules)) {
			l.floor, l.refused = l.from, time.Now()
			break
		}
		if err != nil {
			return nil, l.floor, err
		}
		l.lines, l.from = append(some, l.lines...), first
	}
	if old := now.Add(-memory); l.from.Before(old) && since.After(old) && !l.filling && time.Since(l.deep) > deepFor {
		l.lines, l.from = slices.Clone(l.lines[l.index(old):]), old
	}
	return l.lines[l.index(since):], l.floor, nil
}

// tooOld says that Bybit answered and refused the time that was asked for, with
// whatever code: not a request too many, a bad clock, its own trouble or the key.
func tooOld(err error) bool {
	var e *apiError
	return errors.As(err, &e) && !loginRefused(err) && !coded(err, 10000, 10002, 10006, 10016, 10018, 10019, 10429)
}

// readAgain reads a page of the last day once more. It is an extra: what it
// cannot read soon must not hold up the lines that are there, and waits for the
// next round.
func (l *ledger) readAgain(ctx context.Context, api *client, now time.Time) {
	if l.again.IsZero() {
		if now.Sub(l.checked) < lookBack {
			return
		}
		l.again, l.checked = now, now
	}
	start := now.Add(-later)
	if start.Before(l.from) {
		start = l.from
	}
	if l.again.Before(start) {
		l.again = time.Time{}
		return
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	some, first, err := newest(ctx, api, start, l.again, 1)
	if err != nil {
		l.again = time.Time{}
		return
	}
	i, j := l.index(first), l.index(l.again.Add(time.Millisecond))
	l.lines = slices.Concat(merge(l.lines[:i:i], l.lines[i:j], some), l.lines[j:])
	l.again = first.Add(-time.Millisecond)
}

// index is the place of the first line at or after t.
func (l *ledger) index(t time.Time) int {
	i, _ := slices.BinarySearchFunc(l.lines, t, func(e entry, t time.Time) int {
		if e.TransactionTime.Before(t) {
			return -1
		}
		return 1
	})
	return i
}

// merge adds to lines what old and news have, each line once.
func merge(lines, old, news []entry) []entry {
	seen := map[entry]bool{}
	var some []entry
	for _, e := range append(slices.Clone(old), news...) {
		if !seen[e] {
			some = append(some, e)
		}
		seen[e] = true
	}
	slices.SortStableFunc(some, entry.order)
	return append(lines, some...)
}

// newest reads the end of [from, to]: all of it, or as much as fits into some
// (most) pages, since Bybit gives the newest lines first. It returns the lines, oldest
// first, and the moment they start at.
func newest(ctx context.Context, api *client, from, to time.Time, most int) ([]entry, time.Time, error) {
	if start := to.Add(-week); from.Before(start) {
		from = start
	}
	const path = "/v5/account/transaction-log"
	q := url.Values{"accountType": {"UNIFIED"}, "currency": {"USDT"}, "startTime": {ms(from)}, "endTime": {ms(to)}, "limit": {"50"}}
	list, more, err := somePages[entry](ctx, api, path, q, most)
	if err != nil {
		return nil, to, err
	}
	sorted := slices.IsSortedFunc(list, func(a, b entry) int { return b.TransactionTime.Compare(a.TransactionTime.Time) })
	if more && (!sorted || list[len(list)-1].TransactionTime.Equal(list[0].TransactionTime.Time)) {
		// Bybit does not document the order: then only the whole window will do.
		if list, err = pages[entry](ctx, api, path, q); err != nil {
			return nil, to, err
		}
		more = false
	}
	if more { // the last moment that was read may have more lines
		from = list[len(list)-1].TransactionTime.Add(time.Millisecond)
	}
	list = slices.DeleteFunc(list, func(e entry) bool {
		return e.TransactionTime.Before(from) || e.TransactionTime.After(to)
	})
	return merge(nil, nil, list), from, nil
}

// reach cuts a time to what the log keeps.
func (c *client) reach(since time.Time) time.Time {
	if oldest := c.now().Add(-kept); since.Before(oldest) {
		return oldest
	}
	return since
}

// mark is a place in the deals: the next one is at this time or later, and
// these at exactly this time were given already.
type mark struct {
	at   time.Time
	done []string
}

func (m mark) String() string { return strings.Join(append([]string{ms(m.at)}, m.done...), "-") }

func parseMark(s string) (mark, error) {
	part := strings.Split(s, "-")
	at, err := strconv.ParseInt(part[0], 10, 64)
	if err != nil || at <= 0 {
		return mark{}, errors.New("the cursor is not one of this connector's")
	}
	return mark{time.UnixMilli(at), part[1:]}, nil
}

func short(id string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return strconv.FormatUint(uint64(h.Sum32()), 36)
}

// Deals implements connector.Connector.
func (c *Connector) Deals(ctx context.Context, since time.Time, cursor string) (connector.DealPage, error) {
	api, err := c.connected()
	if err != nil {
		return connector.DealPage{}, err
	}
	m := mark{at: time.UnixMilli(api.reach(since).UnixMilli())}
	fresh := time.Duration(0)
	if cursor != "" {
		if m, err = parseMark(cursor); err != nil {
			return connector.DealPage{}, err
		}
		if len(m.done) == 0 {
			fresh = 10 * time.Second // the next page of one read
		}
	} else {
		fresh = c.logAge(ctx, api)
	}
	lines, floor, err := api.log.read(ctx, api, m.at, fresh, cursor == "")
	if err != nil {
		return connector.DealPage{}, err
	}
	const most = 1000
	p := connector.DealPage{HistoryFrom: api.now().Add(-kept)}
	if floor.After(p.HistoryFrom) {
		p.HistoryFrom = floor
	}
	next := mark{at: m.at, done: slices.Clone(m.done)}
	twice := map[string]int{}
	for _, e := range lines {
		if !e.trade() {
			continue
		}
		d, err := deal(e)
		if err != nil {
			return connector.DealPage{}, err
		}
		if twice[d.ID]++; twice[d.ID] > 1 { // one trade that closed and opened, in two lines
			d.ID += "/" + strconv.Itoa(twice[d.ID])
		}
		if d.Time.Equal(m.at) && slices.Contains(m.done, short(d.ID)) {
			continue
		}
		if !d.Time.Equal(next.at) {
			if len(p.Deals) >= most { // a page ends between two moments
				p.HasMore, p.NextCursor = true, mark{at: d.Time}.String()
				return p, nil
			}
			next = mark{at: d.Time}
		}
		// The cursor has room for 25. More at one moment come twice, not never.
		if len(next.done) < 25 {
			next.done = append(next.done, short(d.ID))
		}
		p.Deals = append(p.Deals, d)
	}
	p.NextCursor = next.String()
	return p, nil
}

func deal(e entry) (connector.Deal, error) {
	side, ok := sides[e.Side]
	if !ok || !e.Qty.set || !e.Size.set || !e.TradePrice.set || !e.Fee.set || !e.CashFlow.set || e.TransactionTime.IsZero() {
		return connector.Deal{}, fmt.Errorf("Bybit gave an incomplete trade of %s (%s)", e.Symbol, e.Type)
	}
	id := e.TradeID
	if id == "" {
		id = e.key()
	}
	profit := e.CashFlow.money()
	d := connector.Deal{ID: id, OrderID: e.OrderID, PositionID: e.Symbol, Symbol: e.Symbol, Side: side, Volume: e.Qty.Decimal, Price: e.TradePrice.Decimal,
		Time: e.TransactionTime.Time, Fee: e.Fee.money().Neg(), Profit: &profit, Swap: &connector.Decimal{}, Reference: e.OrderLinkID, Entry: connector.EntryIn}
	// Size is what the position is after the trade, negative when short.
	size, qty := e.Size.Rat(), e.Qty.Rat()
	if side == connector.Sell {
		size.Neg(size)
	}
	// Both now count in the direction of the trade.
	switch {
	case size.Sign() <= 0:
		d.Entry = connector.EntryOut
	case size.Cmp(qty) < 0:
		d.Entry = connector.EntryInOut
	}
	return d, nil
}

// key is an id for a line that has no trade: with the time, because Bybit gives
// the same id to more than one line.
func (e entry) key() string {
	return fmt.Sprintf("%s-%s-%s", e.Type, short(e.ID+" "+e.Symbol+" "+e.TradeID+" "+e.Change.String()), ms(e.TransactionTime.Time))
}

var movements = map[string]connector.BalanceOpKind{
	"TRANSFER_IN": connector.Deposit, "TRANSFER_OUT": connector.Withdrawal,
	"SETTLEMENT": connector.Interest, // funding
	"INTEREST":   connector.Interest,
	"AIRDROP":    connector.Credit, "BONUS": connector.Credit, "BONUS_RECOLLECT": connector.Credit,
	"BONUS_TRANSFER_IN": connector.Credit, "BONUS_TRANSFER_OUT": connector.Credit,
	"FEE_REFUND": connector.Fee,
}

// BalanceOps implements connector.BalanceOpsProvider: every line of the log that
// changed the USDT balance and is not a trade in a USDT contract.
func (c *Connector) BalanceOps(ctx context.Context, since time.Time) (connector.BalanceOps, error) {
	api, err := c.connected()
	if err != nil {
		return connector.BalanceOps{}, err
	}
	from := api.reach(since)
	lines, floor, err := api.log.read(ctx, api, from, c.logAge(ctx, api), false)
	if err != nil {
		return connector.BalanceOps{}, err
	}
	if floor.After(from) {
		from = floor
	}
	out := connector.BalanceOps{Source: connector.SourceTerminal, Complete: true, CoveredFrom: from}
	twice := map[string]int{}
	for _, e := range lines {
		if e.trade() {
			continue
		}
		if e.Type == "" || !e.Change.set || e.TransactionTime.IsZero() {
			return connector.BalanceOps{}, errors.New("Bybit gave an incomplete transaction")
		}
		if e.Change.IsZero() {
			continue
		}
		kind, ok := movements[e.Type]
		if !ok {
			kind = connector.Adjustment
		}
		id := e.key()
		if twice[id]++; twice[id] > 1 {
			id += "/" + strconv.Itoa(twice[id])
		}
		out.Ops = append(out.Ops, connector.BalanceOp{ID: id, Time: e.TransactionTime.Time, Kind: kind, Amount: e.Change.money(), Currency: "USDT", Comment: strings.TrimSpace(e.Type + " " + e.Symbol)})
	}
	return out, nil
}
