package venue

import (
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

// kept is how long Bybit keeps the transaction log.
const kept = 2 * 365 * 24 * time.Hour

// entry is a line of the transaction log: a trade with what it earned, funding,
// a transfer, or anything else that changed the balance.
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

// log reads the USDT lines of [from, to], oldest first, but at most of width.
// Bybit gives the newest first, so a window with too many lines is made shorter
// until all of it can be read. It returns the end of what it read and the width
// to go on with.
func log(ctx context.Context, api *client, from, to time.Time, width time.Duration) ([]entry, time.Time, time.Duration, error) {
	const some = 10 // pages of 50
	if width <= 0 || width > week {
		width = week
	}
	if to.Sub(from) > width {
		to = from.Add(width)
	}
	for {
		q := url.Values{"accountType": {"UNIFIED"}, "currency": {"USDT"}, "startTime": {ms(from)}, "endTime": {ms(to)}, "limit": {"50"}}
		limit := some
		if to.Sub(from) < time.Second {
			limit = maxPages // it cannot be made any shorter
		}
		list, more, err := somePages[entry](ctx, api, "/v5/account/transaction-log", q, limit)
		if err != nil {
			return nil, to, 0, err
		}
		if more && limit == maxPages {
			return nil, to, 0, errors.New("Bybit has too many transactions in one second")
		}
		if more {
			// These lines cover the end of the window: that much time fits.
			oldest := to
			for _, e := range list {
				if e.TransactionTime.Before(oldest) {
					oldest = e.TransactionTime.Time
				}
			}
			to = from.Add(min(to.Sub(oldest), to.Sub(from)/2))
			continue
		}
		seen := map[string]bool{}
		list = slices.DeleteFunc(list, func(e entry) bool {
			at := e.TransactionTime.UnixMilli()
			skip := seen[e.ID] || at < from.UnixMilli() || at > to.UnixMilli()
			seen[e.ID] = true
			return skip
		})
		slices.SortStableFunc(list, func(a, b entry) int { return a.TransactionTime.Compare(b.TransactionTime.Time) })
		return list, to, 2 * max(to.Sub(from), time.Second), nil
	}
}

// reach cuts a time to what the log keeps.
func (c *client) reach(since time.Time) time.Time {
	if oldest := c.now().Add(-kept); since.Before(oldest) {
		return oldest
	}
	return since
}

// mark is a place in the log: the next line to read is at this time or later,
// and these trades at exactly this time were read already. width is how much
// time to read at once.
type mark struct {
	at    time.Time
	width time.Duration
	done  []string
}

func (m mark) String() string {
	return strings.Join(append([]string{ms(m.at), strconv.FormatInt(m.width.Milliseconds(), 10)}, m.done...), "-")
}

func parseMark(s string) (mark, error) {
	part := strings.Split(s, "-")
	if len(part) >= 2 {
		at, err := strconv.ParseInt(part[0], 10, 64)
		width, err2 := strconv.ParseInt(part[1], 10, 32) // a week fits
		if err == nil && err2 == nil && at > 0 && width >= 0 {
			return mark{time.UnixMilli(at), time.Duration(width) * time.Millisecond, part[2:]}, nil
		}
	}
	return mark{}, errors.New("the cursor is not one of this connector's")
}

func short(id string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return strconv.FormatUint(uint64(h.Sum32()), 36)
}

// Deals implements connector.Connector. A page is a piece of the transaction
// log, which is the one place where Bybit tells what a trade earned.
func (c *Connector) Deals(ctx context.Context, since time.Time, cursor string) (connector.DealPage, error) {
	api, err := c.connected()
	if err != nil {
		return connector.DealPage{}, err
	}
	m := mark{at: api.reach(since)}
	if cursor != "" {
		if m, err = parseMark(cursor); err != nil {
			return connector.DealPage{}, err
		}
	}
	now := api.now()
	if m.at.After(now) {
		return connector.DealPage{NextCursor: m.String(), HistoryFrom: now.Add(-kept)}, nil
	}
	list, to, width, err := log(ctx, api, m.at, now, m.width)
	if err != nil {
		return connector.DealPage{}, err
	}
	p := connector.DealPage{HasMore: to.Before(now), HistoryFrom: now.Add(-kept)}
	next := mark{at: m.at, done: slices.Clone(m.done)}
	for _, e := range list {
		if !e.trade() {
			continue
		}
		same := e.TransactionTime.UnixMilli() == m.at.UnixMilli()
		if same && slices.Contains(m.done, short(e.TradeID)) {
			continue
		}
		d, err := deal(e)
		if err != nil {
			return connector.DealPage{}, err
		}
		p.Deals = append(p.Deals, d)
		if e.TransactionTime.UnixMilli() != next.at.UnixMilli() {
			next = mark{at: e.TransactionTime.Time}
		}
		// The cursor has room for 25. More at one moment come twice, not never.
		if len(next.done) < 25 {
			next.done = append(next.done, short(e.TradeID))
		}
	}
	if p.HasMore {
		next = mark{at: time.UnixMilli(to.UnixMilli() + 1), width: min(width, week)}
	}
	p.NextCursor = next.String()
	return p, nil
}

func deal(e entry) (connector.Deal, error) {
	side, ok := sides[e.Side]
	if !ok || e.TradeID == "" || !e.Qty.set || !e.Size.set || !e.TradePrice.set || !e.Fee.set || !e.CashFlow.set || e.TransactionTime.IsZero() {
		return connector.Deal{}, fmt.Errorf("Bybit gave an incomplete trade of %s", e.Symbol)
	}
	d := connector.Deal{ID: e.TradeID, OrderID: e.OrderID, PositionID: e.Symbol, Symbol: e.Symbol, Side: side, Volume: e.Qty.Decimal, Price: e.TradePrice.Decimal,
		Time: e.TransactionTime.Time, Fee: e.Fee.Neg(), Profit: &e.CashFlow.Decimal, Swap: &connector.Decimal{}, Reference: e.OrderLinkID, Entry: connector.EntryIn}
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
	out := connector.BalanceOps{Source: connector.SourceTerminal, Complete: true, CoveredFrom: from}
	now := api.now()
	width := week
	for !from.After(now) {
		list, to, next, err := log(ctx, api, from, now, width)
		if err != nil {
			return connector.BalanceOps{}, err
		}
		for _, e := range list {
			if e.trade() {
				continue
			}
			if e.ID == "" || !e.Change.set {
				return connector.BalanceOps{}, errors.New("Bybit gave an incomplete transaction")
			}
			if e.Change.IsZero() {
				continue
			}
			kind, ok := movements[e.Type]
			if !ok {
				kind = connector.Adjustment
			}
			out.Ops = append(out.Ops, connector.BalanceOp{ID: e.ID, Time: e.TransactionTime.Time, Kind: kind, Amount: e.Change.Decimal, Currency: "USDT", Comment: strings.TrimSpace(e.Type + " " + e.Symbol)})
		}
		from, width = time.UnixMilli(to.UnixMilli()+1), next
	}
	return out, nil
}
