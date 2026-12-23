package sample

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connectors/testkit"
)

// Bugs are the mistakes of real connectors.
type Bugs struct {
	Error5xxIsRejected   bool // a 5xx or a lost answer is taken for a refusal
	DuplicateIsRejected  bool
	ReceivedIsFilled     bool // "received" is reported as a fill
	Retries              bool // an order without an answer is sent again
	NoReduceOnly         bool // a close is a plain order the other way
	CloseWithoutLook     bool // and does not look which side the position has
	FindSwallowsErrors   bool // a failed search says "not found"
	FindOnlyOrders       bool // the fills are not asked
	FindCoversEverything bool
	FirstPageOnly        bool // of open orders, deals and movements
	OrdersAlwaysComplete bool
	IgnoresWithdraw      bool
	IgnoresHedge         bool
	DropsStopLoss        bool // a stop loss is left out in silence
	ModifyClearsOther    bool // changing one stop removes the other
	LeaksSecret          bool // in an error text
	OtherAddress         bool // it asks for something nobody allowed
	OwnClock             bool // requests carry our clock
	LoginRefusedIsError  bool
	NoContext            bool // an order call ignores its deadline
	DealsWithoutProfit   bool
	ForgetsCursor        bool // deals start at the end after a failure
	FormingBar           bool
	NoRateLimit          bool // a 429 is any other error
	GarbageIsEmpty       bool // an answer that cannot be read is an empty one
	PartialIsFilled      bool
	FeeSign              bool
	StaysConnected       bool // after Disconnect
	CancelIsFilled       bool // cancelling a finished order counts as success
	UnclearIsRejected    bool // every code of the broker is taken for a refusal
	SendsAgainUnseen     bool // an order that cannot be read back yet is sent again
	SendsAgainLater      bool // in the background
	StopLossSecond       bool // the stop loss follows in a request of its own
	ChangeIsRejected     bool // a cancel or change without an answer
	ChangeRetries        bool
	SendsAnyKind         bool // also kinds and times in force it does not know
	DropsTIF             bool
	KeyInURL             bool
	WrongCurrency        bool
	IgnoresRightsError   bool // the key's rights could not be read
	AnyErrorIsLogin      bool // at Connect
	FindFirstFill        bool
	FindIgnoresOrders    bool // the orders could not be read
	FindSevenDays        bool // but says that it covered more
	FindNoStops          bool
	ForgottenIsFilled    bool
	PartIsStillWorking   bool // an order that ended with a part never ends
	OrdersIgnoreLimits   bool // the limit orders could not be read
	OrdersTotalVolume    bool // the whole volume instead of what is open
	OpsIgnoreError       bool
	PollsThenSendsAgain  bool
	PollsThenRejects     bool
	FindIgnoresFills     bool // the fills could not be read and there is no order
	CloseErrorIsRejected bool
	CloseSendsAgain      bool
	ClockIsNeverRead     bool // after Connect
	StopsAreIOC          bool // in the book
	StopLossAmended      bool // of a pending order
	TooManyIsNothing     bool // a read that was refused for its rate is an empty answer
	RestingIsPartial     bool // a part of an order that still works is final
	FirstPageOfFills     bool
	CloseUnseenRejected  bool
	CloseUnseenAgain     bool
	DealsSkipTooMany     bool
	PositionWithoutSwap  bool
	OpsShareID           bool
	QuoteTimeOfCall      bool
	OpsIDIsPlace         bool
	OpsCoverEverything   bool
}

// Connector is the connector to the sample broker.
type Connector struct {
	http *http.Client
	bugs Bugs

	mu     sync.Mutex
	key    connector.Secret
	offset time.Duration // the broker's clock minus ours
	state  connector.SessionState
	close  connector.CloseOnlyReason
	quotes map[string]connector.Quote // the last ones: their time is that of the last change
}

var (
	_ connector.BarsProvider       = (*Connector)(nil)
	_ connector.BalanceOpsProvider = (*Connector)(nil)
	_ connector.Modifier           = (*Connector)(nil)
)

// New returns a connector that talks through t.
func New(t http.RoundTripper, b Bugs) *Connector {
	return &Connector{http: &http.Client{Transport: t}, bugs: b, state: connector.Restarting, quotes: map[string]connector.Quote{}}
}

// refused is the broker's own "no": it did nothing.
type refused string

func (e refused) Error() string { return "the broker refused: " + string(e) }

// call asks the broker. Only a [refused] says that nothing was done.
func (c *Connector) call(ctx context.Context, method, path string, q url.Values, body, out any) (next string, err error) {
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return "", err
		}
		payload = bytes.NewReader(b)
	}
	if c.bugs.NoContext && method == http.MethodPost {
		ctx = context.WithoutCancel(ctx)
	}
	if c.bugs.KeyInURL {
		q = url.Values{"key": {c.key.Reveal()}}
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://"+Host+path+"?"+q.Encode(), payload)
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	key, now := c.key, time.Now().Add(c.offset)
	c.mu.Unlock()
	if c.bugs.OwnClock {
		now = time.Now()
	}
	req.Header.Set("X-Key", key.Reveal())
	req.Header.Set("X-Time", now.Format(time.RFC3339Nano))
	res, err := c.http.Do(req)
	if err != nil {
		if c.bugs.LeaksSecret {
			err = fmt.Errorf("%w (key %s)", err, key.Reveal())
		}
		return "", err
	}
	defer res.Body.Close()
	switch {
	case res.StatusCode == http.StatusTooManyRequests && !c.bugs.NoRateLimit:
		after, _ := strconv.Atoi(res.Header.Get("Retry-After"))
		return "", &connector.RateLimitedError{RetryAfter: time.Duration(after) * time.Second}
	case res.StatusCode != http.StatusOK:
		return "", fmt.Errorf("HTTP %d", res.StatusCode)
	}
	var e envelope
	if err := json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&e); err != nil {
		if c.bugs.GarbageIsEmpty {
			return "", nil
		}
		return "", fmt.Errorf("the answer cannot be read: %w", err)
	}
	if e.Code == string(unclear) && !c.bugs.UnclearIsRejected {
		return "", errors.New(e.Code)
	}
	if e.Code != "" {
		return "", refused(e.Code)
	}
	if out != nil {
		if err := json.Unmarshal(e.Data, out); err != nil {
			return "", fmt.Errorf("the answer cannot be read: %w", err)
		}
	}
	return e.Next, nil
}

// read asks once more after a clock that ran away.
func (c *Connector) read(ctx context.Context, path string, q url.Values, out any) (string, error) {
	next, err := c.call(ctx, http.MethodGet, path, q, nil, out)
	if limited := (*connector.RateLimitedError)(nil); c.bugs.TooManyIsNothing && errors.As(err, &limited) {
		return "", nil
	}
	if errors.Is(err, refused("time")) && !c.bugs.ClockIsNeverRead {
		if err = c.syncClock(ctx); err == nil {
			next, err = c.call(ctx, http.MethodGet, path, q, nil, out)
		}
	}
	return next, err
}

func (c *Connector) syncClock(ctx context.Context) error {
	var t time.Time
	sent := time.Now()
	if _, err := c.call(ctx, http.MethodGet, "/time", nil, nil, &t); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offset = t.Sub(sent.Add(time.Since(sent) / 2))
	return nil
}

func all[T any](ctx context.Context, c *Connector, path string, q url.Values) ([]T, error) {
	q = url.Values(http.Header(q).Clone())
	if q == nil {
		q = url.Values{}
	}
	var out []T
	for {
		var items []T
		next, err := c.read(ctx, path, q, &items)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		if next == "" || c.bugs.FirstPageOnly {
			return out, nil
		}
		q.Set("page", next)
	}
}

// Connect implements connector.Connector.
func (c *Connector) Connect(ctx context.Context, env connector.Env) (connector.Session, error) {
	c.mu.Lock()
	c.key, _ = env.Credentials.Get("api_key")
	c.mu.Unlock()
	if err := c.syncClock(ctx); err != nil {
		return connector.Session{}, err
	}
	if c.bugs.OtherAddress {
		_, _ = c.call(ctx, http.MethodPost, "/withdraw", nil, orderBody{}, nil)
	}
	var a accountBody
	_, err := c.read(ctx, "/account", nil, &a)
	if errors.Is(err, refused("login")) && !c.bugs.LoginRefusedIsError || err != nil && c.bugs.AnyErrorIsLogin {
		return c.set(connector.Session{State: connector.Locked, Reason: connector.LoginRefused}), nil
	}
	if err != nil {
		return connector.Session{}, err
	}
	var k testkit.Key
	if _, err := c.read(ctx, "/key", nil, &k); err != nil && !c.bugs.IgnoresRightsError {
		return connector.Session{}, err
	}
	s := connector.Session{State: connector.Connected}
	switch {
	case k.Withdraw && !c.bugs.IgnoresWithdraw:
		s.CloseOnly, s.Detail = connector.KeyCanWithdraw, "switch off the key's right to withdraw"
	case k.Hedge && !c.bugs.IgnoresHedge:
		s.CloseOnly, s.Detail = connector.AccountMode, "switch the account to one position per symbol"
	}
	return c.set(s), nil
}

func (c *Connector) set(s connector.Session) connector.Session {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state, c.close = s.State, s.CloseOnly
	return s
}

// Session implements connector.Connector.
func (c *Connector) Session(context.Context) (connector.Session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := connector.Session{State: c.state, CloseOnly: c.close}
	if s.State == connector.Locked {
		s.Reason = connector.LoginRefused
	}
	return s, nil
}

// Disconnect implements connector.Connector.
func (c *Connector) Disconnect(context.Context) error {
	if !c.bugs.StaysConnected {
		c.set(connector.Session{State: connector.Restarting})
	}
	return nil
}

// Account implements connector.Connector.
func (c *Connector) Account(ctx context.Context) (connector.Account, error) {
	var a accountBody
	if _, err := c.read(ctx, "/account", nil, &a); err != nil {
		return connector.Account{}, err
	}
	currency := "USDT"
	if c.bugs.WrongCurrency {
		currency = "USD"
	}
	return connector.Account{Login: Login, Server: Host, TradeMode: connector.Demo, Currency: currency, Balance: a.Balance, Equity: a.Equity, TradingAllowed: true, ServerTime: a.Time}, nil
}

// Symbols implements connector.Connector.
func (c *Connector) Symbols(ctx context.Context) ([]connector.SymbolSpec, error) {
	in, err := all[testkit.Instrument](ctx, c, "/instruments", nil)
	var out []connector.SymbolSpec
	for _, i := range in {
		out = append(out, connector.SymbolSpec{Name: i.Symbol, VolumeMin: i.Min, VolumeMax: i.Max, VolumeStep: i.Step, TickSize: i.Tick, Digits: 2, TradeDirections: connector.Both})
	}
	return out, err
}

// Quotes implements connector.Connector.
func (c *Connector) Quotes(ctx context.Context, symbols []string) ([]connector.Quote, error) {
	in, err := all[testkit.Instrument](ctx, c, "/instruments", nil)
	var out []connector.Quote
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, i := range in {
		if slices.Contains(symbols, i.Symbol) {
			q := connector.Quote{Symbol: i.Symbol, Bid: i.Bid, Ask: i.Ask, Time: time.Now(), DataQuality: connector.Fresh}
			if old, ok := c.quotes[i.Symbol]; ok && old.Bid.Equal(q.Bid) && old.Ask.Equal(q.Ask) && !c.bugs.QuoteTimeOfCall {
				q.Time = old.Time
			}
			c.quotes[i.Symbol] = q
			out = append(out, q)
		}
	}
	return out, err
}

// Positions implements connector.Connector.
func (c *Connector) Positions(ctx context.Context) ([]connector.Position, error) {
	ps, err := all[testkit.Position](ctx, c, "/positions", nil)
	var out []connector.Position
	for _, p := range ps {
		x := connector.Position{ID: p.Symbol, Symbol: p.Symbol, Side: p.Side, Volume: p.Volume, Price: p.Price, SL: p.SL, TP: p.TP, OpenedAt: p.Opened, Profit: &connector.Decimal{}, Swap: &connector.Decimal{}}
		if c.bugs.PositionWithoutSwap {
			x.Swap = nil
		}
		out = append(out, x)
	}
	return out, err
}

// Orders implements connector.Connector.
func (c *Connector) Orders(ctx context.Context) (connector.Book, error) {
	open, err := all[orderBody](ctx, c, "/open", url.Values{"kind": {"limit"}})
	if err != nil && !c.bugs.OrdersAlwaysComplete && !c.bugs.OrdersIgnoreLimits {
		return connector.Book{}, err
	}
	stops, err := all[orderBody](ctx, c, "/open", url.Values{"kind": {"stop"}})
	if err != nil && !c.bugs.OrdersAlwaysComplete {
		return connector.Book{}, err
	}
	open = append(open, stops...)
	b := connector.Book{Complete: true}
	for _, o := range open {
		if c.bugs.OrdersTotalVolume {
			o.Volume = o.Total
		}
		if c.bugs.StopsAreIOC && o.Kind == connector.Stop {
			o.TIF = connector.IOC
		}
		b.Orders = append(b.Orders, connector.PendingOrder{ID: o.ID, Symbol: o.Symbol, Side: o.Side, Kind: o.Kind, Volume: o.Volume, Price: *o.Price, SL: o.SL, TP: o.TP, TIF: o.TIF, CreatedAt: o.Created, Reference: o.Reference})
	}
	return b, nil
}

// Deals implements connector.Connector; the cursor is the page to go on with.
func (c *Connector) Deals(ctx context.Context, since time.Time, cursor string) (connector.DealPage, error) {
	q := url.Values{"since": {"0"}, "page": {cursor}}
	var fills []testkit.Fill
	next, err := c.read(ctx, "/fills", q, &fills)
	if err != nil {
		limited := (*connector.RateLimitedError)(nil)
		if c.bugs.ForgetsCursor || c.bugs.DealsSkipTooMany && errors.As(err, &limited) {
			return connector.DealPage{NextCursor: strconv.Itoa(1 << 20)}, nil
		}
		return connector.DealPage{}, err
	}
	from, _ := strconv.Atoi(cursor)
	p := connector.DealPage{NextCursor: strconv.Itoa(from + len(fills)), HasMore: next != "" && !c.bugs.FirstPageOnly}
	for _, f := range fills {
		if f.Time.Before(since) {
			continue
		}
		d := connector.Deal{ID: f.ID, OrderID: f.OrderID, PositionID: f.Symbol, Symbol: f.Symbol, Side: f.Side, Volume: f.Volume, Price: f.Price, Time: f.Time,
			Fee: f.Fee.Neg(), Swap: &connector.Decimal{}, Profit: &f.Profit, Reference: f.Reference, Entry: connector.EntryIn}
		if c.bugs.DealsWithoutProfit {
			d.Profit = nil
		}
		if c.bugs.FeeSign {
			d.Fee = f.Fee
		}
		if f.Closed.Sign() > 0 {
			d.Entry = connector.EntryInOut
			if f.Closed.Equal(f.Volume) {
				d.Entry = connector.EntryOut
			}
		}
		p.Deals = append(p.Deals, d)
	}
	return p, nil
}

// kept is how long the sample broker keeps its history.
const kept = 30 * 24 * time.Hour

// Find implements connector.Connector.
func (c *Connector) Find(ctx context.Context, ref string, since time.Time) (connector.Found, error) {
	f := connector.Found{CoveredFrom: since}
	if oldest := time.Now().Add(-kept); since.Before(oldest) && !c.bugs.FindCoversEverything {
		f.CoveredFrom = oldest
	}
	list, err := all[orderBody](ctx, c, "/history", url.Values{"ref": {ref}})
	if c.bugs.FindIgnoresOrders {
		err = nil
	}
	if c.bugs.FindSevenDays || c.bugs.FindNoStops {
		list = slices.DeleteFunc(list, func(o orderBody) bool {
			return c.bugs.FindSevenDays && time.Since(o.Created) > 7*24*time.Hour || c.bugs.FindNoStops && o.Kind == connector.Stop
		})
	}
	var fills []testkit.Fill
	if err == nil && !c.bugs.FindOnlyOrders {
		fills, err = all[testkit.Fill](ctx, c, "/fills", url.Values{"ref": {ref}})
		if c.bugs.FindSevenDays {
			fills = slices.DeleteFunc(fills, func(f testkit.Fill) bool { return time.Since(f.Time) > 7*24*time.Hour })
		}
		if c.bugs.FindNoStops && len(list) == 0 {
			fills = nil
		}
		if c.bugs.FindFirstFill && len(fills) > 1 {
			fills = fills[:1]
		}
		if c.bugs.FirstPageOfFills && len(fills) > page {
			fills = fills[:page]
		}
		if c.bugs.FindIgnoresFills && len(list) == 0 {
			err = nil
		}
	}
	if err != nil {
		if c.bugs.FindSwallowsErrors {
			return f, nil
		}
		return connector.Found{}, err
	}
	if len(list) == 0 && len(fills) > 0 { // forgotten, but it filled
		// It ended, or the broker would still have it; how much it was for is
		// not known, and the platform compares the fills with its own order.
		list = []orderBody{{ID: fills[0].OrderID, State: connector.StateCancelled}}
		if c.bugs.ForgottenIsFilled {
			list[0].State = connector.StateFilled
		}
	}
	for _, o := range list {
		if c.bugs.PartIsStillWorking && o.State == connector.StateCancelled && len(fills) > 0 {
			o.State = connector.StatePartiallyFilled
		}
		found := connector.FoundOrder{ID: o.ID, Reference: ref, State: o.State, Message: o.Reason}
		for _, x := range fills {
			if x.OrderID != o.ID {
				continue
			}
			found.Executions = append(found.Executions, connector.Execution{ID: x.ID, Volume: x.Volume, Price: x.Price, Time: x.Time})
			found.PositionIDs = []string{x.Symbol}
		}
		f.Orders = append(f.Orders, found)
	}
	return f, nil
}

// send sends an order once and reads back what became of it.
func (c *Connector) send(ctx context.Context, o orderBody) connector.Outcome {
	var id string
	_, err := c.call(ctx, http.MethodPost, "/order", nil, o, &id)
	if err != nil && c.bugs.Retries {
		_, err = c.call(ctx, http.MethodPost, "/order", nil, o, &id)
	}
	if err != nil && c.bugs.SendsAgainLater {
		go func() {
			time.Sleep(200 * time.Millisecond)
			_, _ = c.call(context.WithoutCancel(ctx), http.MethodPost, "/order", nil, o, nil)
		}()
	}
	if errors.Is(err, refused("time")) && !c.bugs.ClockIsNeverRead {
		_ = c.syncClock(ctx) // for the next order; this one is refused
	}
	var no refused
	switch {
	case errors.As(err, &no) && (no != refused(testkit.Duplicate) || c.bugs.DuplicateIsRejected):
		return connector.Rejected(connector.RejectOther, err.Error())
	case err != nil && c.bugs.Error5xxIsRejected:
		return connector.Rejected(connector.RejectOther, err.Error())
	case err != nil:
		return connector.Uncertain(err.Error())
	case c.bugs.ReceivedIsFilled:
		return connector.Filled(id, []connector.Execution{{ID: "1", Volume: o.Volume, Price: connector.DecimalFromInt(1), Time: time.Now()}}, o.Symbol)
	}
	f, err := c.Find(ctx, o.Reference, time.Now().Add(-time.Hour))
	if err == nil && len(f.Orders) == 0 && c.bugs.SendsAgainUnseen {
		_, _ = c.call(ctx, http.MethodPost, "/order", nil, o, nil)
	}
	if c.bugs.PollsThenSendsAgain || c.bugs.PollsThenRejects {
		for i := 0; i < 5 && err == nil && len(f.Orders) == 0; i++ {
			time.Sleep(20 * time.Millisecond)
			f, err = c.Find(ctx, o.Reference, time.Now().Add(-time.Hour))
		}
		if err == nil && len(f.Orders) == 0 && c.bugs.PollsThenRejects {
			return connector.Rejected(connector.RejectOther, "never arrived")
		}
		if err == nil && len(f.Orders) == 0 {
			_, _ = c.call(ctx, http.MethodPost, "/order", nil, o, nil)
		}
	}
	if err != nil || len(f.Orders) != 1 {
		return connector.Uncertain("received; it could not be read back")
	}
	switch x := f.Orders[0]; {
	case x.State == connector.StateFilled, len(x.Executions) > 0 && c.bugs.PartialIsFilled:
		return connector.Filled(x.ID, x.Executions, o.Symbol)
	case (x.State == connector.StateCancelled || c.bugs.RestingIsPartial) && len(x.Executions) > 0:
		return connector.PartiallyFilled(x.ID, x.Executions, o.Symbol)
	case x.State == connector.StateRejected:
		return connector.Rejected(connector.RejectOther, x.Message)
	default:
		return connector.Uncertain("received; " + string(x.State))
	}
}

// Place implements connector.Connector.
func (c *Connector) Place(ctx context.Context, r connector.OrderRequest) connector.Outcome {
	known := slices.Contains([]connector.OrderKind{connector.Market, connector.Limit, connector.Stop}, r.Kind) &&
		slices.Contains([]connector.TimeInForce{connector.GTC, connector.IOC}, r.TIF)
	if !known && !c.bugs.SendsAnyKind {
		return connector.Rejected(connector.RejectOther, "this order type or time in force is not supported")
	}
	o := orderBody{Reference: r.Reference, Symbol: r.Symbol, Side: r.Side, Kind: r.Kind, TIF: r.TIF, Volume: r.Volume, Price: r.Price, SL: r.SL, TP: r.TP}
	if c.bugs.DropsTIF {
		o.TIF = ""
	}
	pending := r.Kind != connector.Market
	if c.bugs.DropsStopLoss || c.bugs.StopLossSecond && !pending || c.bugs.StopLossAmended && pending {
		o.SL = nil
	}
	out := c.send(ctx, o)
	if c.bugs.StopLossAmended && r.SL != nil && pending {
		if f, err := c.Find(ctx, r.Reference, time.Now().Add(-time.Hour)); err == nil && len(f.Orders) == 1 {
			_, _ = c.call(ctx, http.MethodPost, "/amend", nil, orderBody{ID: f.Orders[0].ID, SL: r.SL}, nil)
		}
	}
	if c.bugs.StopLossSecond && r.SL != nil && r.Kind == connector.Market {
		_, _ = c.call(ctx, http.MethodPost, "/stops", nil, orderBody{Symbol: r.Symbol, SL: r.SL}, nil)
	}
	return out
}

// Close implements connector.Connector.
func (c *Connector) Close(ctx context.Context, r connector.CloseRequest) connector.Outcome {
	o := orderBody{Reference: r.Reference, Symbol: r.Symbol, Side: connector.Sell, Kind: connector.Market, Volume: r.Volume, Reduce: !c.bugs.NoReduceOnly}
	if r.Side == connector.Sell {
		o.Side = connector.Buy
	}
	if c.bugs.CloseWithoutLook { // takes the side from the account instead of the request
		if ps, err := c.Positions(ctx); err == nil && len(ps) == 1 && ps[0].Side == connector.Sell {
			o.Side = connector.Buy
		}
	}
	if c.bugs.CloseErrorIsRejected || c.bugs.CloseSendsAgain {
		if _, err := c.call(ctx, http.MethodPost, "/order", nil, o, nil); err == nil {
			return connector.Uncertain("received")
		} else if c.bugs.CloseErrorIsRejected {
			return connector.Rejected(connector.RejectOther, err.Error())
		}
	}
	out := c.send(ctx, o)
	if c.bugs.CloseUnseenRejected || c.bugs.CloseUnseenAgain {
		if f, err := c.Find(ctx, r.Reference, time.Now().Add(-time.Hour)); err == nil && len(f.Orders) == 0 {
			if c.bugs.CloseUnseenRejected {
				return connector.Rejected(connector.RejectOther, "never arrived")
			}
			return c.send(ctx, o)
		}
	}
	return out
}

// Cancel implements connector.Connector.
func (c *Connector) Cancel(ctx context.Context, r connector.CancelRequest) connector.Outcome {
	out := c.change(ctx, "/cancel", orderBody{ID: r.OrderID})
	if c.bugs.CancelIsFilled {
		return connector.Filled(r.OrderID, []connector.Execution{{ID: "1", Volume: connector.DecimalFromInt(1), Price: connector.DecimalFromInt(1), Time: time.Now()}}, "1")
	}
	return out
}

func (c *Connector) change(ctx context.Context, path string, o orderBody) connector.Outcome {
	_, err := c.call(ctx, http.MethodPost, path, nil, o, nil)
	if err != nil && c.bugs.ChangeRetries {
		_, err = c.call(ctx, http.MethodPost, path, nil, o, nil)
	}
	if err != nil && c.bugs.ChangeIsRejected {
		return connector.Rejected(connector.RejectOther, err.Error())
	}
	var no refused
	if errors.As(err, &no) && no != refused(testkit.NoChange) {
		return connector.Rejected(connector.RejectOther, err.Error())
	}
	if err != nil {
		return connector.Uncertain(err.Error())
	}
	return connector.Uncertain("changed; confirm by reading")
}

// Modify implements connector.Modifier.
func (c *Connector) Modify(ctx context.Context, r connector.ModifyRequest) connector.Outcome {
	o := orderBody{ID: r.TargetID, Symbol: r.TargetID, Price: r.Price, SL: r.SL, TP: r.TP}
	if r.ClearSL || c.bugs.ModifyClearsOther && r.SL == nil {
		o.SL = &connector.Decimal{}
	}
	if r.ClearTP || c.bugs.ModifyClearsOther && r.TP == nil {
		o.TP = &connector.Decimal{}
	}
	if r.TargetKind == connector.TargetPosition {
		return c.change(ctx, "/stops", o)
	}
	return c.change(ctx, "/amend", o)
}

// Bars implements connector.BarsProvider.
func (c *Connector) Bars(ctx context.Context, symbol string, tf connector.Timeframe, start, end time.Time) ([]connector.Bar, error) {
	bars, err := all[connector.Bar](ctx, c, "/bars", url.Values{"symbol": {symbol}, "tf": {string(tf)},
		"from": {strconv.FormatInt(start.UnixMilli(), 10)}, "to": {strconv.FormatInt(end.UnixMilli(), 10)}})
	return slices.DeleteFunc(bars, func(b connector.Bar) bool {
		return b.Time.Before(start) || !b.Time.Before(end) || !c.bugs.FormingBar && b.Time.Add(tf.Duration()).After(time.Now())
	}), err
}

// BalanceOps implements connector.BalanceOpsProvider.
func (c *Connector) BalanceOps(ctx context.Context, since time.Time) (connector.BalanceOps, error) {
	moves, err := all[testkit.Movement](ctx, c, "/moves", nil)
	if err != nil && !c.bugs.OpsIgnoreError {
		return connector.BalanceOps{}, err
	}
	b := connector.BalanceOps{Source: connector.SourceTerminal, Complete: true, CoveredFrom: since}
	if oldest := time.Now().Add(-kept); since.Before(oldest) && !c.bugs.OpsCoverEverything {
		b.CoveredFrom = oldest
	}
	for _, m := range moves {
		if c.bugs.OpsShareID && m.Symbol != "" {
			m.ID = m.Symbol
		}
		if c.bugs.OpsIDIsPlace {
			if m.Time.Before(since) {
				continue
			}
			m.ID = strconv.Itoa(len(b.Ops) + 1)
		}
		b.Ops = append(b.Ops, connector.BalanceOp{ID: m.ID, Time: m.Time, Kind: m.Kind, Amount: m.Amount, Currency: "USDT"})
	}
	return b, nil
}
