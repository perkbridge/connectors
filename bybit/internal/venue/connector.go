// Package venue is PerkBridge's connector to Bybit: USDT perpetual futures on a
// unified account, one position per symbol, over the v5 REST API
// (https://bybit-exchange.github.io/docs/v5/intro).
package venue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

const (
	live = "https://api.bybit.com"
	demo = "https://api-demo.bybit.com"

	// recheck is how often the rights of the key and the account's mode are read.
	recheck = 5 * time.Minute
)

// Connector is the connector of one account.
type Connector struct {
	http *http.Client
	// streamHTTP is for the streams in a test, else nil.
	streamHTTP *http.Client

	mu      sync.Mutex
	api     *client // nil before Connect
	uid     string
	session connector.Session
	trading bool // the key may place orders and change positions
	checked time.Time
	// hedged are the symbols that Bybit last reported with two positions.
	hedged map[string]bool
	// pending are the orders of the last book: a change needs the symbol, which
	// never changes, and the platform sends the id only.
	pending map[string]target
	// quotes are the last ones: Bybit does not tell when a price changed. They
	// stay when a stream or a login ends.
	quotes map[string]lastQuotes
	// round has the answers for the calls that follow [Connector.Account];
	// watched are the symbols of the last calls for quotes and when they came.
	round   *round
	watched map[string]time.Time
}

type target struct {
	symbol      string
	conditional bool
}

var (
	_ connector.BarsProvider       = (*Connector)(nil)
	_ connector.BalanceOpsProvider = (*Connector)(nil)
	_ connector.Modifier           = (*Connector)(nil)
)

// New returns a connector that sends its requests through t, or through the
// account's proxy when t is nil.
func New(t http.RoundTripper) *Connector {
	var streamHTTP *http.Client
	if t != nil {
		streamHTTP = &http.Client{Transport: t}
	}
	if t == nil {
		t = http.DefaultTransport
		if d, ok := t.(*http.Transport); ok {
			// Several requests run at once: their connections stay open, or each
			// one would begin with a new one.
			d = d.Clone()
			d.MaxIdleConnsPerHost = 16
			t = d
		}
	}
	return &Connector{
		streamHTTP: streamHTTP,
		http: &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse // a signed request goes to Bybit only
		}},
		session: connector.Session{State: connector.Restarting},
		quotes:  map[string]lastQuotes{},
	}
}

// Connect implements connector.Connector.
func (c *Connector) Connect(ctx context.Context, env connector.Env) (connector.Session, error) {
	base := env.Params.Get("api_url")
	if base != live && base != demo {
		return connector.Session{}, errors.New("api_url is not an address of Bybit that this connector knows")
	}
	key, _ := env.Credentials.Get("api_key")
	secret, _ := env.Credentials.Get("api_secret")
	uid := env.Credentials.Reveal("uid")
	if key.Empty() || secret.Empty() || uid == "" {
		return connector.Session{}, errors.New("the login needs the UID, the API key and the API secret")
	}
	api := &client{http: c.http, base: base, key: key, secret: secret, pace: newPacer(env.RateBudget), log: newLedger(), streamHTTP: c.streamHTTP}
	api.prices = newPriceFeed(api.now, c.streamed)
	c.mu.Lock()
	if c.api != nil {
		c.api.end()
	}
	c.api, c.uid, c.session, c.trading = api, uid, connector.Session{State: connector.Restarting}, false
	c.hedged, c.pending = nil, nil
	c.round, c.watched = nil, nil
	c.mu.Unlock()
	if err := api.get(ctx, "/v5/market/time", nil, nil); err != nil { // sets the clock
		return connector.Session{}, err
	}
	s, err := c.check(ctx, api, uid)
	if err == nil && s.State == connector.Connected {
		api.listen()
	}
	return s, err
}

// Session implements connector.Connector. From time to time it looks at the key
// and the account's mode again.
func (c *Connector) Session(ctx context.Context) (connector.Session, error) {
	c.mu.Lock()
	s, api, uid := c.session, c.api, c.uid
	due := s.State == connector.Connected && time.Since(c.checked) > recheck
	if due {
		c.checked = time.Now().Add(time.Minute - recheck) // again in a minute if this fails
	}
	c.mu.Unlock()
	if due {
		if now, err := c.check(ctx, api, uid); err == nil {
			return now, nil
		}
	}
	return s, nil
}

// Disconnect implements connector.Connector.
func (c *Connector) Disconnect(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.session = connector.Session{State: connector.Restarting}
	if c.api != nil {
		c.api.end()
	}
	c.http.CloseIdleConnections()
	return nil
}

// harmless are the groups of rights that cannot move money out of the account.
var harmless = []string{"ContractTrade", "Derivatives", "Spot", "Options", "Exchange", "CopyTrading", "BlockTrade", "NFT", "Affiliate"}

// check reads what the key may do and how the account is set up. It changes
// nothing at Bybit.
func (c *Connector) check(ctx context.Context, api *client, uid string) (connector.Session, error) {
	s, trading, err := c.rights(ctx, api, uid)
	if err == nil && s.State == connector.Connected && s.CloseOnly == "" {
		s, err = c.mode(ctx, api)
	}
	if loginRefused(err) {
		s, err = connector.Session{State: connector.Locked, Reason: connector.LoginRefused, Detail: err.Error()}, nil
	}
	if err != nil {
		return connector.Session{}, err
	}
	if s.State == connector.Locked {
		api.hush() // the stream would be refused too
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.api == api { // no other Connect came in between
		c.session, c.trading, c.checked = s, trading, time.Now()
	}
	return s, nil
}

func (c *Connector) rights(ctx context.Context, api *client, uid string) (s connector.Session, trading bool, err error) {
	var k struct {
		ReadOnly    int
		UserID      connectorID
		Permissions map[string][]string
	}
	err = api.get(ctx, "/v5/user/query-api", nil, &k)
	if api.base == demo && coded(err, 10017, 10032) {
		// Bybit does not document this request for demo accounts. There is no
		// money to take out of one, and then the UID is not checked either.
		return connector.Session{State: connector.Connected}, true, nil
	}
	if err != nil {
		return s, false, err
	}
	if k.UserID == "" || k.Permissions == nil {
		return s, false, errors.New("Bybit did not say what the key may do")
	}
	if string(k.UserID) != uid {
		return connector.Session{State: connector.Locked, Reason: connector.LoginRefused, Detail: "The API key belongs to another Bybit account than the UID you entered."}, false, nil
	}
	var danger []string
	for group, rights := range k.Permissions {
		if len(rights) > 0 && !slices.Contains(harmless, group) {
			danger = append(danger, group+" ("+strings.Join(rights, ", ")+")")
		}
	}
	slices.Sort(danger)
	s.State = connector.Connected
	if len(danger) > 0 {
		s.CloseOnly = connector.KeyCanWithdraw
		s.Detail = "Switch off every right of the API key that can move money at Bybit: " + strings.Join(danger, ", ") + ". The connector needs only contract orders and positions."
	}
	contract := k.Permissions["ContractTrade"]
	return s, k.ReadOnly == 0 && slices.Contains(contract, "Order") && slices.Contains(contract, "Position"), nil
}

// connectorID is an id that Bybit writes as a number.
type connectorID string

func (id *connectorID) UnmarshalJSON(b []byte) error {
	*id = connectorID(strings.Trim(string(b), `"`))
	if *id == "0" || *id == "null" {
		*id = ""
	}
	return nil
}

// mode says close only when the account is not kept with one position per symbol
// on a unified account. Isolated and cross margin are both fine.
func (c *Connector) mode(ctx context.Context, api *client) (connector.Session, error) {
	var a struct {
		UnifiedMarginStatus int
		MarginMode          string
	}
	if err := api.get(ctx, "/v5/account/info", nil, &a); err != nil {
		return connector.Session{}, err
	}
	s := connector.Session{State: connector.Connected, CloseOnly: connector.AccountMode}
	switch {
	case a.MarginMode == "":
		return connector.Session{}, errors.New("Bybit did not say which margin mode the account uses")
	case a.UnifiedMarginStatus <= 1:
		s.Detail = "This connector needs a unified trading account: upgrade the account at Bybit."
		return s, nil
	case a.MarginMode == "PORTFOLIO_MARGIN":
		s.Detail = "Portfolio margin is not supported: switch the account to cross or isolated margin at Bybit."
		return s, nil
	}
	// Bybit tells the position mode only with a position, or for a named symbol.
	for _, q := range []url.Values{{"settleCoin": {"USDT"}}, {"symbol": {"BTCUSDT"}}} {
		ps, err := c.positions(ctx, api, q)
		if err != nil {
			return connector.Session{}, err
		}
		if slices.ContainsFunc(ps, func(p position) bool { return p.PositionIdx != 0 }) {
			s.Detail = "Hedge mode is not supported: switch the position mode of USDT perpetual futures to one-way at Bybit."
			return s, nil
		}
	}
	s.CloseOnly = ""
	return s, nil
}

// connected returns the client of the session.
func (c *Connector) connected() (*client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.api == nil || c.session.State != connector.Connected {
		return nil, connector.ErrNotConnected
	}
	return c.api, nil
}

// Account implements connector.Connector. Balance and equity are those of the
// USDT in the account.
func (c *Connector) Account(ctx context.Context) (connector.Account, error) {
	api, err := c.connected()
	if err != nil {
		return connector.Account{}, err
	}
	c.begin(ctx, api)
	var w struct {
		List []struct {
			Coin []struct {
				Coin                                                 string
				WalletBalance, Equity, TotalOrderIM, TotalPositionIM num
			}
		}
	}
	if err := api.get(ctx, "/v5/account/wallet-balance", url.Values{"accountType": {"UNIFIED"}, "coin": {"USDT"}}, &w); err != nil {
		c.drop()
		return connector.Account{}, err
	}
	if len(w.List) != 1 {
		return connector.Account{}, errors.New("Bybit gave no balance of a unified account")
	}
	c.mu.Lock()
	a := connector.Account{Login: c.uid, Server: strings.TrimPrefix(api.base, "https://"), TradeMode: connector.Live, Currency: "USDT", TradingAllowed: c.trading, ServerTime: api.now()}
	c.mu.Unlock()
	if api.base == demo {
		a.TradeMode = connector.Demo
	}
	for _, coin := range w.List[0].Coin {
		if coin.Coin != "USDT" {
			continue
		}
		if !coin.WalletBalance.set || !coin.Equity.set {
			return connector.Account{}, errors.New("Bybit gave no balance or no equity in USDT")
		}
		margin, err := minus(coin.TotalPositionIM.Decimal, coin.TotalOrderIM.Neg())
		if err != nil {
			return connector.Account{}, err
		}
		a.Balance, a.Equity, a.Margin = coin.WalletBalance.money(), coin.Equity.money(), num{margin, true}.money()
		return a, nil
	}
	// Never zero: that would look like a lost account.
	return connector.Account{}, errors.New("Bybit gave no balance in USDT")
}

// Symbols implements connector.Connector: the USDT perpetual futures that trade.
func (c *Connector) Symbols(ctx context.Context) ([]connector.SymbolSpec, error) {
	api, err := c.connected()
	if err != nil {
		return nil, err
	}
	type instrument struct {
		Symbol, BaseCoin, ContractType, Status, SettleCoin string
		PriceFilter                                        struct{ TickSize num }
		LotSizeFilter                                      struct{ MinOrderQty, MaxOrderQty, MaxMktOrderQty, QtyStep num }
	}
	const path = "/v5/market/instruments-info"
	list, err := pages[instrument](ctx, api, path, url.Values{"category": {"linear"}, "limit": {"1000"}})
	if err != nil {
		return nil, err
	}
	// Bybit leaves these out unless they are asked for. They can only be closed
	// here, so an error must not take away the others.
	early, err := pages[instrument](ctx, api, path, url.Values{"category": {"linear"}, "status": {"PreLaunch"}, "limit": {"1000"}})
	if err != nil {
		early = nil
	}
	var out []connector.SymbolSpec
	seen := map[string]bool{}
	for _, i := range append(list, early...) {
		if i.SettleCoin != "USDT" || seen[i.Symbol] {
			continue
		}
		seen[i.Symbol] = true
		// The others are not traded here, but a position that somebody opened at
		// Bybit can be closed.
		directions, what := connector.CloseOnly, "future"
		if i.ContractType == "LinearPerpetual" {
			what = "perpetual future"
			if i.Status == "Trading" {
				directions = connector.Both
			}
		}
		tick, lot := i.PriceFilter.TickSize, i.LotSizeFilter
		if directions == connector.CloseOnly && (tick.price() == nil || lot.MinOrderQty.price() == nil || lot.MaxOrderQty.price() == nil || lot.QtyStep.price() == nil) {
			continue // not open yet
		}
		if !tick.set || !lot.MinOrderQty.set || !lot.MaxOrderQty.set || !lot.QtyStep.set {
			return nil, fmt.Errorf("Bybit gave no tick or no volume limits for %s", i.Symbol)
		}
		largest := lot.MaxOrderQty.Decimal
		if lot.MaxMktOrderQty.set && lot.MaxMktOrderQty.Cmp(largest) < 0 {
			largest = lot.MaxMktOrderQty.Decimal // the platform has one limit for every kind
		}
		one := connector.DecimalFromInt(1)
		out = append(out, connector.SymbolSpec{Name: i.Symbol, Description: i.BaseCoin + " " + what + " in USDT",
			VolumeMin: lot.MinOrderQty.Decimal, VolumeMax: largest, VolumeStep: lot.QtyStep.Decimal,
			TickSize: tick.Decimal, TickValue: &tick.Decimal, ContractSize: &one, Digits: digits(tick.Decimal), TradeDirections: directions})
	}
	return out, nil
}

// digits is the number of decimals of a tick.
func digits(tick connector.Decimal) int {
	_, after, _ := strings.Cut(tick.String(), ".")
	return len(strings.TrimRight(after, "0"))
}

// Quotes implements connector.Connector.
func (c *Connector) Quotes(ctx context.Context, symbols []string) ([]connector.Quote, error) {
	api, err := c.connected()
	if err != nil {
		return nil, err
	}
	symbols = slices.Compact(slices.Sorted(slices.Values(symbols)))
	c.watch(symbols)
	known, rest := api.prices.quotes(symbols)
	if len(rest) == 0 {
		return known, nil
	}
	all, err := use(ctx, c.takeQuotes(api, rest), func() ([]connector.Quote, error) { return c.readQuotes(ctx, api, rest) })
	if err != nil {
		return nil, err
	}
	// The stream may have told of a newer price while the list was read.
	for i, q := range known {
		if now, ok := api.prices.latest.Get(q.Symbol); ok {
			known[i] = now
		}
	}
	all = slices.DeleteFunc(all, func(q connector.Quote) bool { return !slices.Contains(rest, q.Symbol) })
	api.prices.want(all)
	return append(known, all...), nil
}

func (c *Connector) readQuotes(ctx context.Context, api *client, symbols []string) ([]connector.Quote, error) {
	type ticker struct {
		Symbol               string
		Bid1Price, Ask1Price num
		// The volumes at these prices, as Bybit wrote them.
		Bid1Size, Ask1Size string
	}
	queries := []url.Values{{"category": {"linear"}}} // all of them in one answer
	if len(symbols) <= 3 {
		queries = nil
		for _, s := range symbols {
			queries = append(queries, url.Values{"category": {"linear"}, "symbol": {s}})
		}
	}
	// Each in its own request, all at the same time.
	asked := make([]*answer[[]ticker], len(queries))
	for i, q := range queries {
		asked[i] = ask(nil, func() ([]ticker, error) {
			var t struct{ List []ticker }
			err := api.get(ctx, "/v5/market/tickers", q, &t)
			if coded(err, 10001) && len(symbols) <= 3 {
				return nil, nil // there is no such symbol
			}
			return t.List, err
		})
	}
	var out []connector.Quote
	for _, a := range asked {
		list, err := a.wait(ctx)
		if err != nil {
			return nil, err
		}
		at := api.now()
		for _, x := range list {
			if !slices.Contains(symbols, x.Symbol) {
				continue
			}
			quality := connector.Fresh
			if x.Bid1Price.price() == nil || x.Ask1Price.price() == nil {
				quality = connector.NoData
			}
			q := connector.Quote{Symbol: x.Symbol, Bid: x.Bid1Price.Decimal, Ask: x.Ask1Price.Decimal, Time: at, DataQuality: quality}
			out = append(out, c.listed(q, volumes(x.Bid1Size, x.Ask1Size)))
		}
	}
	return out, nil
}

// changed gives a quote the time of the last change of the top of its order
// book: a new best price, or another volume at it (book). The platform finds a
// price feed that stands still by it. The price alone is not enough: the best
// prices of a busy market can stay the same for half a minute while the volumes
// change all the time, and an order would be refused for an old price. The last
// trade and the mark price do not count: they can move while the book stands.
//
// The list and the stream are remembered apart: one that stands still keeps its
// time, also when the other one says something else and both are asked in turn.
// But one of them may have missed what the other one saw meanwhile. So where both
// say the same, the one that spoke last knows since when; and where the other one
// had a change after this one last spoke, the quote is at least as new as that.
func changed(q connector.Quote, book string, own, other *lastQuote) connector.Quote {
	same := func(l *lastQuote) bool { return l.book == book && l.Bid.Equal(q.Bid) && l.Ask.Equal(q.Ask) }
	old := own
	if same(other) && other.seen.After(own.seen) {
		old = other
	}
	since := old.Time
	if !same(other) && other.Time.After(own.seen) {
		since = other.Time
	}
	seen := q.Time
	// The earlier time, in case our idea of Bybit's clock was ahead then.
	if same(old) && since.Before(q.Time) {
		q.Time = since
	}
	*own = lastQuote{q, book, seen}
	return q
}

func (c *Connector) listed(q connector.Quote, book string) connector.Quote {
	c.mu.Lock()
	defer c.mu.Unlock()
	last := c.quotes[q.Symbol]
	q = changed(q, book, &last.list, &last.stream)
	c.quotes[q.Symbol] = last
	return q
}

func (c *Connector) streamed(q connector.Quote, book string) connector.Quote {
	c.mu.Lock()
	defer c.mu.Unlock()
	last := c.quotes[q.Symbol]
	q = changed(q, book, &last.stream, &last.list)
	c.quotes[q.Symbol] = last
	return q
}

// volumes writes two volumes in one way, in case the list and the stream do not.
func volumes(bid, ask string) string {
	plain := func(s string) string {
		if strings.Contains(s, ".") {
			s = strings.TrimSuffix(strings.TrimRight(s, "0"), ".")
		}
		return s
	}
	return plain(bid) + " " + plain(ask)
}

// lastQuote is a quote with the volumes it came with.
type lastQuote struct {
	connector.Quote
	book string
	seen time.Time // when it last came, by Bybit's clock
}

// lastQuotes are the last quotes of a symbol from the list and from the stream.
type lastQuotes struct{ list, stream lastQuote }

type position struct {
	Symbol, Side                                        string
	PositionIdx                                         int
	Size, AvgPrice, TakeProfit, StopLoss, UnrealisedPnl num
	OpenTime, CreatedTime                               millis
}

// positions reads positions and remembers which symbols are in hedge mode. An
// answer for one symbol also has its empty position.
func (c *Connector) positions(ctx context.Context, api *client, q url.Values) ([]position, error) {
	q.Set("category", "linear")
	q.Set("limit", "200")
	read := pages[position]
	if q.Has("symbol") {
		read = firstPage[position] // a symbol has two positions at most
	}
	list, err := read(ctx, api, "/v5/position/list", q)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	hedged := map[string]bool{}
	if q.Has("symbol") { // it says nothing about the others
		for s, h := range c.hedged {
			hedged[s] = h && s != q.Get("symbol")
		}
	}
	for _, p := range list {
		hedged[p.Symbol] = hedged[p.Symbol] || p.PositionIdx != 0
	}
	c.hedged = hedged
	return list, nil
}

// shortLeg marks the id of a short position in hedge mode. That mode is not
// supported, but the platform must see and close what is open.
const shortLeg = ":short"

func (p position) id() string {
	if p.PositionIdx == 2 {
		return p.Symbol + shortLeg
	}
	return p.Symbol
}

// Positions implements connector.Connector.
func (c *Connector) Positions(ctx context.Context) ([]connector.Position, error) {
	api, err := c.connected()
	if err != nil {
		return nil, err
	}
	return use(ctx, c.takePositions(api), func() ([]connector.Position, error) { return c.readPositions(ctx, api) })
}

func (c *Connector) readPositions(ctx context.Context, api *client) ([]connector.Position, error) {
	list, err := c.positions(ctx, api, url.Values{"settleCoin": {"USDT"}})
	if err != nil {
		return nil, err
	}
	out := []connector.Position{}
	seen := map[string]bool{}
	for _, p := range list {
		if p.Size.IsZero() && p.Size.set {
			continue
		}
		side, ok := sides[p.Side]
		if !ok || !p.Size.set || !p.AvgPrice.set || !p.UnrealisedPnl.set {
			return nil, fmt.Errorf("Bybit gave an incomplete position of %s", p.Symbol)
		}
		if seen[p.id()] {
			continue // moved to the next page while we read
		}
		seen[p.id()] = true
		opened := p.OpenTime
		if opened.IsZero() {
			opened = p.CreatedTime // the first position ever on this symbol
		}
		profit := p.UnrealisedPnl.money()
		// Funding is paid from the balance at once, so no position carries any.
		out = append(out, connector.Position{ID: p.id(), Symbol: p.Symbol, Side: side, Volume: p.Size.Decimal, Price: p.AvgPrice.Decimal,
			SL: p.StopLoss.price(), TP: p.TakeProfit.price(), OpenedAt: opened.Time, Profit: &profit, Swap: &connector.Decimal{}})
	}
	return out, nil
}

var sides = map[string]connector.Side{"Buy": connector.Buy, "Sell": connector.Sell}

func bybitSide(s connector.Side) string {
	if s == connector.Buy {
		return "Buy"
	}
	return "Sell"
}

var intervals = map[connector.Timeframe]string{connector.M1: "1", connector.M5: "5", connector.M15: "15", connector.M30: "30", connector.H1: "60", connector.H4: "240", connector.D1: "D"}

// Bars implements connector.BarsProvider: the completed bars that open in
// [start, end), oldest first.
func (c *Connector) Bars(ctx context.Context, symbol string, tf connector.Timeframe, start, end time.Time) ([]connector.Bar, error) {
	api, err := c.connected()
	if err != nil {
		return nil, err
	}
	interval, ok := intervals[tf]
	if !ok {
		return nil, fmt.Errorf("Bybit has no bars of %s", tf)
	}
	const most = 1000
	if now := api.now(); end.After(now) {
		end = now
	}
	var out []connector.Bar
	for from := start; from.Before(end); from = from.Add(most * tf.Duration()) {
		to := from.Add(most * tf.Duration())
		if to.After(end) {
			to = end
		}
		var k struct{ List [][]string }
		q := url.Values{"category": {"linear"}, "symbol": {symbol}, "interval": {interval}, "start": {ms(from)}, "end": {ms(to.Add(-time.Millisecond))}, "limit": {"1000"}}
		if err := api.get(ctx, "/v5/market/kline", q, &k); err != nil {
			return nil, err
		}
		for _, row := range k.List {
			b, err := bar(row)
			if err != nil {
				return nil, err
			}
			if b.Time.Before(from) || !b.Time.Before(to) || b.Time.Add(tf.Duration()).After(api.now()) {
				continue
			}
			out = append(out, b)
		}
	}
	slices.SortFunc(out, func(a, b connector.Bar) int { return a.Time.Compare(b.Time) })
	return slices.CompactFunc(out, func(a, b connector.Bar) bool { return a.Time.Equal(b.Time) }), nil
}

// bar reads start, open, high, low, close, volume and turnover.
func bar(row []string) (connector.Bar, error) {
	bad := errors.New("Bybit gave a bar that cannot be read")
	if len(row) < 6 {
		return connector.Bar{}, bad
	}
	var at millis
	var n [5]connector.Decimal
	err := at.UnmarshalJSON([]byte(row[0]))
	for i := range n {
		d, e := connector.ParseDecimal(row[i+1])
		n[i], err = d, cmp.Or(err, e)
	}
	if err != nil || at.IsZero() {
		return connector.Bar{}, bad
	}
	return connector.Bar{Time: at.Time, Open: n[0], High: n[1], Low: n[2], Close: n[3], Volume: n[4]}, nil
}
