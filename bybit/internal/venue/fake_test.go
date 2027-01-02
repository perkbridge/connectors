package venue

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connectors/testkit"
)

const (
	testUID    = "24617538"
	testKey    = "TESTKEYxxxxxxx"
	testSecret = "TESTSECRETxxxxxxxxxxxx"
)

// fake is Bybit's v5 API over the test kit's broker, as Bybit documents it. It
// is stricter than Bybit where the documents leave something open: every last
// page has a cursor, and an unknown field is refused.
type fake struct {
	b   *testkit.Broker
	mux *http.ServeMux
	mu  sync.Mutex
	// noKeyInfo: this is a demo account that cannot be asked about its key.
	noKeyInfo bool
	wallet    map[string][]string // more rights of the key
	margin    string
	// short is where short positions are in hedge mode, once a test adds one.
	short *testkit.Broker
	// noLately: the list of open orders shows none that ended, as after a
	// restart of Bybit's.
	noLately bool
	// slow is how long every answer takes.
	slow time.Duration
	// late is how long after a trade the list of executions shows it.
	late time.Duration
	// lateOrders is how long after the end of an order its lists show it as it
	// was before, or, with lateGone, not at all.
	lateOrders time.Duration
	lateGone   bool
	// afterOrders is called once, after the first answer of a list of orders.
	afterOrders func()
	// keeps is how old the log may be that is asked for; older is refused. Zero is two years.
	keeps time.Duration
	// bidSize is the volume at the best bid, last the price of the last trade.
	bidSize, last string

	// stream is what the private stream does, nothing when nil: then it refuses
	// the connection.
	stream *fakeStream
	// prices is the public stream, in the same way.
	prices *fakePrices
}

func (f *fake) brokers() []*testkit.Broker {
	if f.short == nil {
		return []*testkit.Broker{f.b}
	}
	return []*testkit.Broker{f.b, f.short}
}

func (f *fake) allOrders() (out []testkit.Order) {
	for _, b := range f.brokers() {
		out = append(out, b.Orders()...)
	}
	return out
}

func (f *fake) allFills() (out []testkit.Fill) {
	for _, b := range f.brokers() {
		out = append(out, b.Fills()...)
	}
	return out
}

func newFake(b *testkit.Broker) *fake {
	f := &fake{b: b, mux: http.NewServeMux(), margin: "REGULAR_MARGIN", bidSize: "1.5", last: "60000"}
	f.mux.HandleFunc("GET /v5/market/time", func(w http.ResponseWriter, _ *http.Request) { f.answer(w, map[string]string{"timeSecond": "1"}, nil) })
	f.get("/v5/market/instruments-info", f.instruments)
	f.get("/v5/market/tickers", f.tickers)
	f.get("/v5/market/kline", f.kline)
	f.get("/v5/user/query-api", f.keyInfo)
	f.get("/v5/account/info", func(url.Values) (any, error) {
		return map[string]any{"unifiedMarginStatus": 5, "marginMode": f.margin}, nil
	})
	f.get("/v5/account/wallet-balance", f.balance)
	f.get("/v5/account/transaction-log", f.log)
	f.get(pathOpen, f.once(f.open))
	f.get(pathHistory, f.once(f.history))
	f.get(pathFills, f.fills)
	f.get("/v5/position/list", f.positions)
	f.post(pathCreate, f.create)
	f.post(pathAmend, f.amend)
	f.post(pathCancel, f.cancel)
	f.post(pathStops, f.stops)
	f.mux.HandleFunc("GET /v5/private", f.private)
	return f
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	time.Sleep(f.slow)
	f.mux.ServeHTTP(w, r)
}

type dict = map[string]any

func bad(text string) error { return &apiError{10001, text} }

func (f *fake) answer(w http.ResponseWriter, result any, err error) {
	code, text := 0, "OK"
	var e *apiError
	if errors.As(err, &e) {
		code, text, result = e.code, e.text, dict{}
	} else if err != nil {
		panic(err)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(dict{"retCode": code, "retMsg": text, "result": result, "retExtInfo": dict{}, "time": f.b.Now().UnixMilli()})
}

func (f *fake) signed(r *http.Request, body []byte) error {
	at, _ := strconv.ParseInt(r.Header.Get("X-BAPI-TIMESTAMP"), 10, 64)
	window, _ := strconv.ParseInt(r.Header.Get("X-BAPI-RECV-WINDOW"), 10, 64)
	if now := f.b.Now().UnixMilli(); at < now-window || at >= now+1000 {
		return &apiError{10002, "invalid request, please check your server timestamp or recv_window param"}
	}
	if r.Header.Get("X-BAPI-API-KEY") != testKey {
		return &apiError{10003, "API key is invalid."}
	}
	mac := hmac.New(sha256.New, []byte(testSecret))
	_, _ = io.WriteString(mac, r.Header.Get("X-BAPI-TIMESTAMP")+testKey+r.Header.Get("X-BAPI-RECV-WINDOW")+r.URL.RawQuery+string(body))
	if r.Header.Get("X-BAPI-SIGN") != hex.EncodeToString(mac.Sum(nil)) {
		return &apiError{10004, "error sign! please check your signature generation algorithm."}
	}
	return nil
}

func (f *fake) get(path string, h func(url.Values) (any, error)) {
	f.mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
		if b, _ := io.ReadAll(r.Body); len(b) > 0 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if !strings.HasPrefix(path, "/v5/market/") {
			if err := f.signed(r, nil); err != nil {
				f.answer(w, nil, err)
				return
			}
		}
		result, err := h(r.URL.Query())
		f.answer(w, result, err)
	})
}

func (f *fake) post(path string, h func(func(any) error) error) {
	f.mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := f.signed(r, body); err != nil {
			f.answer(w, nil, err)
			return
		}
		err := h(func(to any) error {
			d := json.NewDecoder(bytes.NewReader(body))
			d.DisallowUnknownFields()
			if err := d.Decode(to); err != nil {
				return bad("params error: " + err.Error())
			}
			return nil
		})
		f.answer(w, dict{"orderId": "", "orderLinkId": ""}, translate(err))
	})
}

// translate gives the broker's refusals Bybit's codes.
func translate(err error) error {
	var r testkit.Refusal
	if !errors.As(err, &r) {
		return err
	}
	codes := map[testkit.Refusal]int{testkit.UnknownSymbol: 10001, testkit.BadVolume: 10001, testkit.BadPrice: 110003, testkit.BadStops: 10001,
		testkit.NoMoney: 110007, testkit.Duplicate: 110072, testkit.NothingToCut: 110017, testkit.NoSuchOrder: 110001, testkit.NoSuchPos: 10001,
		testkit.ReadOnlyKey: 10005, testkit.NoSuchType: 10001}
	return &apiError{codes[r], string(r)}
}

// page cuts a list. The cursor is encoded for a query, as Bybit's is.
func page(q url.Values, all []dict, limit, most int) (any, error) {
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > most {
			return nil, bad("limit")
		}
		limit = n
	}
	from := 0
	if c := q.Get("cursor"); c != "" {
		n, ok := strings.CutPrefix(c, "at:")
		var err error
		if from, err = strconv.Atoi(n); !ok || err != nil {
			return nil, bad("cursor")
		}
	}
	from = min(from, len(all))
	to := min(from+limit, len(all))
	return dict{"category": "linear", "list": append([]dict{}, all[from:to]...), "nextPageCursor": url.QueryEscape("at:" + strconv.Itoa(max(to, from+1)))}, nil
}

// window reads startTime and endTime: at most 7 days, and unset the last ones.
func (f *fake) window(q url.Values, unset time.Duration) (from, to int64, err error) {
	from, _ = strconv.ParseInt(q.Get("startTime"), 10, 64)
	to, _ = strconv.ParseInt(q.Get("endTime"), 10, 64)
	switch {
	case from == 0 && to == 0:
		to = f.b.Now().UnixMilli()
		from = to - unset.Milliseconds()
	case from == 0:
		from = to - unset.Milliseconds()
	case to == 0:
		to = from + unset.Milliseconds()
	}
	if to < from || to-from > week.Milliseconds() {
		return 0, 0, bad("The time range between startTime and endTime cannot exceed 7 days")
	}
	return from, to, nil
}

func text(d *connector.Decimal) string {
	if d == nil {
		return ""
	}
	return d.String()
}

func (f *fake) keyInfo(url.Values) (any, error) {
	if f.noKeyInfo {
		return nil, &apiError{10032, "Demo trading are not supported."}
	}
	k := f.b.Key()
	rights := map[string][]string{"ContractTrade": {"Order", "Position"}, "Spot": {}, "Wallet": {}, "Options": {}, "Derivatives": {"DerivativesTrade"}, "Exchange": {}, "Earn": {}}
	if k.Withdraw {
		rights["Wallet"] = []string{"AccountTransfer", "Withdraw"}
	}
	for group, r := range f.wallet {
		rights[group] = r
	}
	uid, _ := strconv.Atoi(testUID)
	readOnly := 0
	if k.ReadOnly {
		readOnly = 1
	}
	return dict{"userID": uid, "readOnly": readOnly, "permissions": rights, "uta": 1}, nil
}

func (f *fake) balance(q url.Values) (any, error) {
	if q.Get("accountType") != "UNIFIED" {
		return nil, bad("accountType")
	}
	balance, equity := f.b.Balance()
	return dict{"list": []dict{{"accountType": "UNIFIED", "totalEquity": "1", "coin": []dict{{"coin": "USDT", "walletBalance": balance.String(), "equity": equity.String(), "totalOrderIM": "0", "totalPositionIM": ""}}}}}, nil
}

func (f *fake) instruments(q url.Values) (any, error) {
	var all []dict
	asked := cmp.Or(q.Get("status"), "Trading")
	add := func(in testkit.Instrument, contract, settle, status string) {
		if status != asked {
			return
		}
		all = append(all, dict{"symbol": in.Symbol, "contractType": contract, "status": status, "baseCoin": in.Base, "quoteCoin": in.Quote, "settleCoin": settle,
			"priceFilter":   dict{"tickSize": in.Tick.String()},
			"lotSizeFilter": dict{"minOrderQty": in.Min.String(), "maxOrderQty": in.Max.String(), "maxMktOrderQty": in.Max.String(), "qtyStep": in.Step.String(), "minNotionalValue": "5"}})
	}
	for _, in := range f.b.Instruments() {
		add(in, "LinearPerpetual", "USDT", "Trading")
	}
	other := f.b.Instruments()[0]
	for _, x := range [][4]string{{"BTCPERP", "LinearPerpetual", "USDC", "Trading"}, {"BTCUSDT-25JUN27", "LinearFutures", "USDT", "Trading"}, {"NEWUSDT", "LinearPerpetual", "USDT", "PreLaunch"}} {
		other.Symbol = x[0]
		add(other, x[1], x[2], x[3])
	}
	return page(q, all, 500, 1000)
}

func (f *fake) tickers(q url.Values) (any, error) {
	var all []dict
	for _, in := range f.b.Instruments() {
		if s := q.Get("symbol"); s == "" || s == in.Symbol {
			all = append(all, dict{"symbol": in.Symbol, "bid1Price": in.Bid.String(), "ask1Price": in.Ask.String(),
				"bid1Size": f.bidSize, "ask1Size": "2.5", "lastPrice": f.last, "markPrice": strconv.FormatInt(time.Now().UnixNano(), 10)})
		}
	}
	if len(all) == 0 {
		return nil, bad("params error: symbol invalid")
	}
	return dict{"category": "linear", "list": all}, nil
}

func (f *fake) kline(q url.Values) (any, error) {
	from, _ := strconv.ParseInt(q.Get("start"), 10, 64)
	to, _ := strconv.ParseInt(q.Get("end"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	for tf, name := range intervals {
		if name != q.Get("interval") {
			continue
		}
		rows := [][]string{}
		for _, b := range f.b.Bars(q.Get("symbol"), tf, time.UnixMilli(from), time.UnixMilli(to+1)) {
			rows = append(rows, []string{ms(b.Time), b.Open.String(), b.High.String(), b.Low.String(), b.Close.String(), b.Volume.String(), "1"})
		}
		slices.Reverse(rows)
		return dict{"list": rows[:min(limit, len(rows))]}, nil
	}
	return nil, bad("interval")
}

func (f *fake) index(side connector.Side) int {
	if !f.b.Key().Hedge {
		return 0
	}
	if side == connector.Buy {
		return 1
	}
	return 2
}

func (f *fake) positions(q url.Values) (any, error) {
	if q.Get("symbol") == "" && q.Get("settleCoin") == "" {
		return nil, bad("symbol or settleCoin")
	}
	all := []dict{}
	for _, b := range f.brokers() {
		for _, p := range b.Positions() {
			if s := q.Get("symbol"); s != "" && s != p.Symbol {
				continue
			}
			profit := b.Profit(p.Symbol)
			all = append(all, dict{"symbol": p.Symbol, "side": bybitSide(p.Side), "positionIdx": f.index(p.Side), "size": p.Volume.String(), "avgPrice": p.Price.String(),
				"stopLoss": text(p.SL), "takeProfit": text(p.TP), "unrealisedPnl": profit.String(), "openTime": p.Opened.UnixMilli(), "createdTime": "1600000000000"})
		}
	}
	if s := q.Get("symbol"); s != "" && len(all) == 0 { // the empty one is there too
		for _, side := range []connector.Side{connector.Buy, connector.Sell} {
			if i := f.index(side); i > 0 || side == connector.Buy {
				all = append(all, dict{"symbol": s, "side": "", "positionIdx": i, "size": "0", "avgPrice": "0", "stopLoss": "", "takeProfit": "", "unrealisedPnl": "", "openTime": "0", "createdTime": "1600000000000"})
			}
		}
	}
	return page(q, all, 20, 200)
}

func status(o testkit.Order) string {
	switch o.State {
	case connector.StateFilled:
		return "Filled"
	case connector.StateRejected:
		return "Rejected"
	case connector.StateCancelled:
		return "Cancelled"
	}
	switch {
	case o.Kind == connector.Stop:
		return "Untriggered"
	case len(o.Fills) > 0:
		return "PartiallyFilled"
	}
	return "New"
}

func (f *fake) order(o testkit.Order) dict {
	filled := o.Filled()
	d := dict{"orderId": o.ID, "orderLinkId": o.Reference, "symbol": o.Symbol, "side": bybitSide(o.Side), "orderStatus": status(o), "orderType": "Market", "timeInForce": "IOC", "stopOrderType": "UNKNOWN",
		"rejectReason": "EC_NoError", "price": text(o.Price), "qty": o.Volume.String(), "cumExecQty": filled.String(), "triggerPrice": "", "takeProfit": text(o.TP), "stopLoss": "0.00", "createdTime": ms(o.Created), "updatedTime": ms(o.Updated)}
	if o.SL != nil {
		d["stopLoss"] = o.SL.String()
	}
	if o.State == connector.StateRejected {
		d["rejectReason"] = "EC_Others"
	}
	switch o.Kind {
	case connector.Limit:
		d["orderType"], d["timeInForce"] = "Limit", "GTC"
		if o.TIF == connector.IOC || o.TIF == connector.FOK {
			d["timeInForce"] = strings.ToUpper(string(o.TIF))
		}
	case connector.Stop:
		d["stopOrderType"], d["triggerPrice"], d["price"] = "Stop", o.Price.String(), "0"
	}
	return d
}

// open is Bybit's /v5/order/realtime: open orders, and by id also those that
// ended lately. The stops of a position are orders there too.
func (f *fake) open(q url.Values) (any, error) {
	id, ref := q.Get("orderId"), q.Get("orderLinkId")
	if id == "" && ref == "" && q.Get("settleCoin") == "" {
		return nil, bad("symbol, settleCoin or baseCoin")
	}
	all := []dict{}
	for _, o := range slices.Backward(f.allOrders()) {
		lately := !f.noLately && f.b.Now().Sub(o.Updated) < time.Hour
		switch {
		case id != "" && o.ID != id, id == "" && ref != "" && o.Reference != ref:
		case o.State == connector.StateWorking, (id != "" || ref != "") && lately:
			d := f.order(o)
			if f.behind(o) {
				if f.lateGone {
					continue
				}
				d["orderStatus"], d["cumExecQty"] = "New", "0"
			}
			all = append(all, d)
		}
	}
	if id == "" && ref == "" {
		for _, p := range f.b.Positions() {
			for kind, price := range map[string]*connector.Decimal{"StopLoss": p.SL, "TakeProfit": p.TP} {
				if price != nil {
					all = append(all, dict{"orderId": kind + p.Symbol, "orderLinkId": "", "symbol": p.Symbol, "side": "Sell", "orderStatus": "Untriggered", "orderType": "Market", "timeInForce": "IOC", "stopOrderType": kind,
						"price": "0", "qty": p.Volume.String(), "cumExecQty": "0", "triggerPrice": price.String(), "createdTime": ms(p.Opened)})
				}
			}
		}
	}
	return page(q, all, 20, 50)
}

func (f *fake) behind(o testkit.Order) bool {
	return o.State != connector.StateWorking && f.b.Now().Sub(o.Updated) < f.lateOrders
}

// once calls afterOrders after the answer.
func (f *fake) once(h func(url.Values) (any, error)) func(url.Values) (any, error) {
	return func(q url.Values) (any, error) {
		v, err := h(q)
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.afterOrders != nil {
			f.afterOrders()
			f.afterOrders = nil
		}
		return v, err
	}
}

// history leaves out what was cancelled or rejected unless it is asked for, and
// keeps that for a day.
func (f *fake) history(q url.Values) (any, error) {
	from, to, err := f.window(q, week)
	if err != nil {
		return nil, err
	}
	want := strings.Split(q.Get("orderStatus"), ",")
	all := []dict{}
	for _, o := range slices.Backward(f.allOrders()) {
		s := status(o)
		ended := s == "Cancelled" || s == "Rejected"
		at := o.Created.UnixMilli()
		switch {
		case o.State == connector.StateWorking, f.behind(o), at < from, at > to, q.Get("orderLinkId") != "" && o.Reference != q.Get("orderLinkId"):
		case ended && (!slices.Contains(want, s) || f.b.Now().Sub(o.Updated) > 24*time.Hour), !ended && want[0] != "" && !slices.Contains(want, s):
		default:
			all = append(all, f.order(o))
		}
	}
	return page(q, all, 20, 50)
}

func (f *fake) fills(q url.Values) (any, error) {
	from, to, err := f.window(q, week)
	if err != nil {
		return nil, err
	}
	type want struct{ volume, filled *big.Rat }
	orders := map[string]*want{}
	for _, o := range f.allOrders() {
		orders[o.ID] = &want{volume: o.Volume.Rat(), filled: new(big.Rat)}
	}
	all := []dict{}
	for _, x := range f.allFills() {
		if f.b.Now().Sub(x.Time) < f.late {
			continue
		}
		o := orders[x.OrderID]
		if o == nil { // the order is forgotten; it was for more
			o = &want{big.NewRat(999, 1), new(big.Rat)}
			orders[x.OrderID] = o
		}
		o.filled.Add(o.filled, x.Volume.Rat())
		if at := x.Time.UnixMilli(); at < from || at > to || q.Get("orderLinkId") != "" && x.Reference != q.Get("orderLinkId") {
			continue
		}
		all = append(all, dict{"symbol": x.Symbol, "orderId": x.OrderID, "orderLinkId": x.Reference, "side": bybitSide(x.Side), "execId": x.ID, "execType": "Trade",
			"execPrice": x.Price.String(), "execQty": x.Volume.String(), "orderQty": o.volume.FloatString(8), "leavesQty": new(big.Rat).Sub(o.volume, o.filled).FloatString(8), "execFee": x.Fee.String(), "execTime": ms(x.Time)})
	}
	slices.Reverse(all)
	return page(q, all, 50, 100)
}

func (f *fake) log(q url.Values) (any, error) {
	from, to, err := f.window(q, 24*time.Hour)
	if err != nil {
		return nil, err
	}
	keeps := f.keeps
	if keeps == 0 {
		keeps = 2 * 365 * 24 * time.Hour
	}
	if from < f.b.Now().Add(-keeps).UnixMilli() {
		return nil, bad("startTime is older than what is kept")
	}
	type line struct {
		at time.Time
		d  dict
	}
	var lines []line
	size := map[string]*big.Rat{}
	for _, x := range f.b.Fills() {
		s := size[x.Symbol]
		if s == nil {
			s = new(big.Rat)
			size[x.Symbol] = s
		}
		if x.Side == connector.Buy {
			s.Add(s, x.Volume.Rat())
		} else {
			s.Sub(s, x.Volume.Rat())
		}
		lines = append(lines, line{x.Time, dict{"id": "log-" + x.ID, "symbol": x.Symbol, "category": "linear", "side": bybitSide(x.Side), "type": "TRADE", "currency": "USDT", "tradeId": x.ID, "orderId": x.OrderID, "orderLinkId": x.Reference,
			"qty": x.Volume.String(), "size": s.FloatString(8), "tradePrice": x.Price.String(), "fee": x.Fee.String(), "cashFlow": x.Profit.String(), "funding": "", "change": "1"}})
	}
	for n, m := range f.b.Movements() {
		// An id is not unique, also in Bybit's documents.
		d := dict{"id": "log-X" + strconv.Itoa(100000+n%7), "symbol": m.Symbol, "category": "", "side": "None", "type": "TRANSFER_IN", "currency": "USDT", "tradeId": "", "qty": "", "size": "", "tradePrice": "", "fee": "", "cashFlow": m.Amount.String(), "change": m.Amount.String()}
		switch m.Kind {
		case connector.Withdrawal:
			d["type"] = "TRANSFER_OUT"
		case connector.Interest:
			d["type"], d["category"], d["cashFlow"], d["funding"] = "SETTLEMENT", "linear", "0", m.Amount.String()
		}
		lines = append(lines, line{m.Time, d})
	}
	slices.SortStableFunc(lines, func(a, b line) int { return a.at.Compare(b.at) })
	all := []dict{}
	for _, l := range slices.Backward(lines) {
		if at := l.at.UnixMilli(); at >= from && at <= to {
			l.d["transactionTime"] = ms(l.at)
			all = append(all, l.d)
		}
	}
	return page(q, all, 20, 50)
}

func number(s string) *connector.Decimal {
	if s == "" {
		return nil
	}
	d, err := connector.ParseDecimal(s)
	if err != nil {
		return nil
	}
	return &d
}

func (f *fake) create(read func(any) error) error {
	var b createBody
	if err := read(&b); err != nil {
		return err
	}
	side, ok := sides[b.Side]
	if b.Category != "linear" || !ok || number(b.Qty) == nil || b.OrderLinkID == "" || len(b.OrderLinkID) > 36 {
		return bad("params error")
	}
	if held := f.index(side); f.b.Key().Hedge != (b.PositionIdx != 0) || held != 0 && !b.ReduceOnly && b.PositionIdx != held || held != 0 && b.ReduceOnly && b.PositionIdx == held {
		return bad("position idx not match position mode")
	}
	if b.ReduceOnly && (b.TakeProfit != "" || b.StopLoss != "") {
		return bad("tp/sl with reduceOnly")
	}
	if (b.TakeProfit != "" || b.StopLoss != "") && b.TpslMode != "Full" {
		return bad("tpslMode")
	}
	o := testkit.Order{Reference: b.OrderLinkID, Symbol: b.Symbol, Side: side, Volume: *number(b.Qty), Price: number(b.Price), SL: number(b.StopLoss), TP: number(b.TakeProfit), ReduceOnly: b.ReduceOnly}
	switch {
	case b.TriggerPrice != "":
		rises := 2
		if side == connector.Buy {
			rises = 1
		}
		if b.OrderType != "Market" || b.TriggerDirection != rises || b.TriggerBy != "LastPrice" {
			return bad("trigger")
		}
		o.Kind, o.Price = connector.Stop, number(b.TriggerPrice)
	case b.OrderType == "Market" && b.TimeInForce == "IOC" && b.Price == "":
		o.Kind, o.TIF = connector.Market, connector.IOC
	case b.OrderType == "Limit" && slices.Contains([]string{"GTC", "IOC", "FOK"}, b.TimeInForce):
		o.Kind, o.TIF = connector.Limit, connector.TimeInForce(strings.ToLower(b.TimeInForce))
	default:
		return bad("orderType or timeInForce")
	}
	broker := f.b
	if f.short != nil && b.PositionIdx == 2 {
		broker = f.short
	}
	_, err := broker.Submit(o)
	return err
}

func (f *fake) amend(read func(any) error) error {
	var b struct {
		Category, Symbol, OrderID, Price, TriggerPrice string
		stopsBody
	}
	if err := read(&b); err != nil {
		return err
	}
	o, err := f.find(b.Symbol, b.OrderID)
	if err != nil {
		return err
	}
	if o.Kind == connector.Stop && b.Price != "" || o.Kind != connector.Stop && b.TriggerPrice != "" {
		return bad("price of the wrong kind")
	}
	err = f.b.Amend(o.ID, testkit.Change{Price: number(b.Price + b.TriggerPrice), SL: number(b.StopLoss), TP: number(b.TakeProfit)})
	if errors.Is(err, testkit.NoChange) {
		return bad("The order remains unchanged as the parameters entered match the existing ones.")
	}
	return err
}

func (f *fake) find(symbol, id string) (testkit.Order, error) {
	for _, o := range f.allOrders() {
		if o.ID == id && o.Symbol == symbol {
			return o, nil
		}
	}
	return testkit.Order{}, testkit.NoSuchOrder
}

func (f *fake) cancel(read func(any) error) error {
	var b struct{ Category, Symbol, OrderID string }
	if err := read(&b); err != nil {
		return err
	}
	o, err := f.find(b.Symbol, b.OrderID)
	if err != nil {
		return err
	}
	return f.b.Cancel(o.ID)
}

func (f *fake) stops(read func(any) error) error {
	var b struct {
		Category, Symbol string
		PositionIdx      *int
		stopsBody
	}
	if err := read(&b); err != nil {
		return err
	}
	if b.PositionIdx == nil || b.TpslMode != "Full" {
		return bad("positionIdx and tpslMode are required")
	}
	// Bybit does not say what happens to a stop that is left out: here it goes.
	zero := connector.Decimal{}
	c := testkit.Change{SL: number(b.StopLoss), TP: number(b.TakeProfit)}
	if c.SL == nil {
		c.SL = &zero
	}
	if c.TP == nil {
		c.TP = &zero
	}
	broker := f.b
	if f.short != nil && *b.PositionIdx == 2 {
		broker = f.short
	}
	err := broker.SetStops(b.Symbol, c)
	if errors.Is(err, testkit.NoChange) {
		return &apiError{34040, "not modified"}
	}
	return err
}

func say(code int, text string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(dict{"retCode": code, "retMsg": text, "result": dict{}, "retExtInfo": dict{}, "time": time.Now().UnixMilli()})
	}
}

func build(tb testing.TB) (*testkit.Rig, *fake) {
	d := connector.MustDecimal
	b := testkit.NewBroker(testkit.Options{Balance: d("10000"), Instruments: []testkit.Instrument{
		{Symbol: "BTCUSDT", Base: "BTC", Quote: "USDT", Tick: d("0.10"), Step: d("0.001"), Min: d("0.001"), Max: d("100"), Bid: d("60000"), Ask: d("60000.1")},
		{Symbol: "ETHUSDT", Base: "ETH", Quote: "USDT", Tick: d("0.01"), Step: d("0.01"), Min: d("0.01"), Max: d("1000"), Bid: d("3000"), Ask: d("3000.01")},
	}})
	f := newFake(b)
	s := testkit.NewServer(tb, f)
	login := func(key string) connector.Credentials {
		return connector.NewCredentials(map[string]string{"uid": testUID, "api_key": key, "api_secret": testSecret})
	}
	// The stream has its own server: the kit's counts and faults are for the API.
	private := testkit.NewServer(tb, http.HandlerFunc(f.streams))
	r := &testkit.Rig{
		Connector: New(byHost{s.Transport(), private.Transport()}), Broker: b, Server: s, Symbol: "BTCUSDT", Volume: d("0.01"),
		Env:      connector.Env{Credentials: login(testKey), Params: connector.NewParams(map[string]string{"api_url": live}), RateBudget: 100000},
		BadLogin: login("ANOTHERKEYxxxx"),
		Place:    testkit.Endpoint{Method: http.MethodPost, Path: pathCreate},
		Cancel:   testkit.Endpoint{Method: http.MethodPost, Path: pathCancel},
		Modify:   []testkit.Endpoint{{Method: http.MethodPost, Path: pathAmend}, {Method: http.MethodPost, Path: pathStops}},
		Account:  connector.Account{Login: testUID, Server: "api.bybit.com", TradeMode: connector.Live, Currency: "USDT"},
		Kinds:    []connector.OrderKind{connector.Market, connector.Limit, connector.Stop},
		TIFs:     []connector.TimeInForce{connector.GTC, connector.IOC, connector.FOK},
		Window:   week,
		TooMany:  say(10006, "Too many visits!"), Unclear: say(10000, "Server Timeout"), Hosts: []string{"api.bybit.com"},
	}
	for _, p := range []string{"/v5/market/time", "/v5/market/instruments-info", "/v5/market/tickers", "/v5/market/kline", "/v5/user/query-api", "/v5/account/info", "/v5/account/wallet-balance", "/v5/account/transaction-log", pathOpen, pathHistory, pathFills, "/v5/position/list"} {
		r.Allowed = append(r.Allowed, testkit.Endpoint{Method: http.MethodGet, Path: p})
	}
	for _, p := range []string{pathCreate, pathAmend, pathCancel, pathStops} {
		r.Allowed = append(r.Allowed, testkit.Endpoint{Method: http.MethodPost, Path: p})
	}
	tb.Cleanup(func() { _ = r.Connector.Disconnect(context.Background()) })
	return r, f
}

// byHost sends what is for the stream to its own server.
type byHost struct{ api, stream *http.Transport }

func (t byHost) RoundTrip(r *http.Request) (*http.Response, error) {
	if h := r.URL.Host; h == "stream.bybit.com" || h == "stream-demo.bybit.com" {
		return t.stream.RoundTrip(r)
	}
	return t.api.RoundTrip(r)
}

// TestRules runs every rule of the test kit, without the stream and with it.
func TestRules(t *testing.T) {
	t.Run("lists", func(t *testing.T) {
		testkit.Run(t, func(tb testing.TB) *testkit.Rig { r, _ := build(tb); return r })
	})
	t.Run("stream", func(t *testing.T) {
		testkit.Run(t, func(tb testing.TB) *testkit.Rig {
			r, f := build(tb)
			f.stream, f.prices = &fakeStream{}, &fakePrices{}
			return r
		})
	})
}
