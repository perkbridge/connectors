package testkit_test

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connectors/testkit"
	"github.com/perkbridge/connectors/testkit/internal/sample"
)

func rig(bugs sample.Bugs) func(testing.TB) *testkit.Rig {
	return func(tb testing.TB) *testkit.Rig {
		d := connector.MustDecimal
		b := testkit.NewBroker(testkit.Options{Balance: d("10000"), Instruments: []testkit.Instrument{
			{Symbol: "BTCUSDT", Base: "BTC", Quote: "USDT", Tick: d("0.1"), Step: d("0.001"), Min: d("0.001"), Max: d("100"), Bid: d("60000"), Ask: d("60000.1")},
			{Symbol: "ETHUSDT", Base: "ETH", Quote: "USDT", Tick: d("0.01"), Step: d("0.01"), Min: d("0.01"), Max: d("1000"), Bid: d("3000"), Ask: d("3000.01")},
		}})
		s := testkit.NewServer(tb, sample.API(b))
		r := &testkit.Rig{
			Connector: sample.New(s.Transport(), bugs), Broker: b, Server: s, Symbol: "BTCUSDT", Volume: d("0.01"),
			Env:      connector.Env{Credentials: connector.NewCredentials(map[string]string{"api_key": sample.Secret})},
			BadLogin: connector.NewCredentials(map[string]string{"api_key": "another-secret"}),
			Place:    testkit.Endpoint{Method: http.MethodPost, Path: "/order"},
			Cancel:   testkit.Endpoint{Method: http.MethodPost, Path: "/cancel"},
			Modify:   []testkit.Endpoint{{Method: http.MethodPost, Path: "/amend"}, {Method: http.MethodPost, Path: "/stops"}},
			Account:  connector.Account{Login: sample.Login, Server: sample.Host, TradeMode: connector.Demo, Currency: "USDT"},
			Kinds:    []connector.OrderKind{connector.Market, connector.Limit, connector.Stop},
			TIFs:     []connector.TimeInForce{connector.GTC, connector.IOC},
			Window:   25 * 24 * time.Hour,
			TooMany:  sample.TooMany, Unclear: sample.Unclear, Hosts: []string{sample.Host},
		}
		for _, p := range []string{"/time", "/account", "/key", "/instruments", "/positions", "/bars", "/open", "/history", "/fills", "/moves"} {
			r.Allowed = append(r.Allowed, testkit.Endpoint{Method: http.MethodGet, Path: p})
		}
		for _, p := range []string{"/order", "/cancel", "/amend", "/stops"} {
			r.Allowed = append(r.Allowed, testkit.Endpoint{Method: http.MethodPost, Path: p})
		}
		return r
	}
}

// The sample connector keeps every rule.
func TestSample(t *testing.T) { testkit.Run(t, rig(sample.Bugs{})) }

// Every known mistake is caught by the case made for it.
func TestMistakes(t *testing.T) {
	for name, m := range map[string]struct {
		bugs sample.Bugs
		by   []string
	}{
		"5xx is rejected":            {sample.Bugs{Error5xxIsRejected: true}, []string{"order-answer-lost", "order-request-lost", "order-bad-gateway", "order-server-error", "order-garbage", "order-slow", "close-answer-lost"}},
		"duplicate is rejected":      {sample.Bugs{DuplicateIsRejected: true}, []string{"duplicate-reference"}},
		"received is filled":         {sample.Bugs{ReceivedIsFilled: true}, []string{"received-not-placed", "refused-later", "partial-fill", "pending-orders"}},
		"retries":                    {sample.Bugs{Retries: true}, []string{"order-answer-lost", "order-request-lost", "order-bad-gateway", "close-answer-lost", "too-many-requests"}},
		"no reduce-only":             {sample.Bugs{NoReduceOnly: true}, []string{"close-never-opens"}},
		"close without look":         {sample.Bugs{CloseWithoutLook: true}, []string{"close-never-opens"}},
		"find swallows errors":       {sample.Bugs{FindSwallowsErrors: true}, []string{"find-incomplete", "filled-while-down"}},
		"find asks orders only":      {sample.Bugs{FindOnlyOrders: true}, []string{"forgotten-order", "market-order"}},
		"find covers everything":     {sample.Bugs{FindCoversEverything: true}, []string{"not-found"}},
		"first page only":            {sample.Bugs{FirstPageOnly: true}, []string{"pending-orders", "deals", "balance-ops"}},
		"orders always complete":     {sample.Bugs{OrdersAlwaysComplete: true}, []string{"orders-incomplete"}},
		"ignores withdraw":           {sample.Bugs{IgnoresWithdraw: true}, []string{"key-can-withdraw"}},
		"ignores hedge":              {sample.Bugs{IgnoresHedge: true}, []string{"account-mode"}},
		"drops the stop loss":        {sample.Bugs{DropsStopLoss: true}, []string{"market-order", "pending-orders", "stop-loss"}},
		"modify clears the other":    {sample.Bugs{ModifyClearsOther: true}, []string{"modify-position", "modify-order"}},
		"leaks a secret":             {sample.Bugs{LeaksSecret: true}, []string{"order-answer-lost", "outage"}},
		"another address":            {sample.Bugs{OtherAddress: true}, []string{"account", "deals"}},
		"own clock":                  {sample.Bugs{OwnClock: true}, []string{"clock"}},
		"refused login is error":     {sample.Bugs{LoginRefusedIsError: true}, []string{"login-refused"}},
		"ignores the deadline":       {sample.Bugs{NoContext: true}, []string{"order-slow"}},
		"deals without profit":       {sample.Bugs{DealsWithoutProfit: true}, []string{"market-order", "close", "deals"}},
		"deals skip after error":     {sample.Bugs{ForgetsCursor: true}, []string{"deals-incomplete"}},
		"forming bar":                {sample.Bugs{FormingBar: true}, []string{"bars"}},
		"429 is any error":           {sample.Bugs{NoRateLimit: true}, []string{"too-many-requests"}},
		"garbage is empty":           {sample.Bugs{GarbageIsEmpty: true}, []string{"outage"}},
		"partial is filled":          {sample.Bugs{PartialIsFilled: true}, []string{"partial-fill"}},
		"fee with the wrong sign":    {sample.Bugs{FeeSign: true}, []string{"deals"}},
		"connected after the end":    {sample.Bugs{StaysConnected: true}, []string{"disconnect"}},
		"unclear is rejected":        {sample.Bugs{UnclearIsRejected: true}, []string{"order-unclear", "order-unclear-lost", "changes-lost"}},
		"sent again when not seen":   {sample.Bugs{SendsAgainUnseen: true}, []string{"received-not-placed"}},
		"sent again later":           {sample.Bugs{SendsAgainLater: true}, []string{"order-answer-lost", "order-bad-gateway", "close-answer-lost"}},
		"stop loss after the order":  {sample.Bugs{StopLossSecond: true}, []string{"stop-loss-with-order"}},
		"change is rejected":         {sample.Bugs{ChangeIsRejected: true}, []string{"changes-lost"}},
		"change is sent again":       {sample.Bugs{ChangeRetries: true}, []string{"changes-lost"}},
		"sends any kind":             {sample.Bugs{SendsAnyKind: true}, []string{"unsupported"}},
		"drops the time in force":    {sample.Bugs{DropsTIF: true}, []string{"unsupported"}},
		"key in the address":         {sample.Bugs{KeyInURL: true}, []string{"account"}},
		"wrong currency":             {sample.Bugs{WrongCurrency: true}, []string{"account"}},
		"rights not read":            {sample.Bugs{IgnoresRightsError: true}, []string{"connect-incomplete"}},
		"any error is refused login": {sample.Bugs{AnyErrorIsLogin: true}, []string{"connect-incomplete"}},
		"first fill only":            {sample.Bugs{FindFirstFill: true}, []string{"many-fills"}},
		"find ignores orders":        {sample.Bugs{FindIgnoresOrders: true}, []string{"find-incomplete"}},
		"find of seven days":         {sample.Bugs{FindSevenDays: true}, []string{"old-orders"}},
		"find without stops":         {sample.Bugs{FindNoStops: true}, []string{"triggered-stop", "pending-orders"}},
		"forgotten is filled":        {sample.Bugs{ForgottenIsFilled: true}, []string{"forgotten-order"}},
		"part is still working":      {sample.Bugs{PartIsStillWorking: true}, []string{"partial-fill", "fills-while-resting"}},
		"limit orders not read":      {sample.Bugs{OrdersIgnoreLimits: true}, []string{"orders-incomplete"}},
		"whole volume in the book":   {sample.Bugs{OrdersTotalVolume: true}, []string{"fills-while-resting"}},
		"balance ops not read":       {sample.Bugs{OpsIgnoreError: true}, []string{"balance-ops"}},
		"balance ops of ten years":   {sample.Bugs{OpsCoverEverything: true}, []string{"balance-ops"}},
		"polls, then sends again":    {sample.Bugs{PollsThenSendsAgain: true}, []string{"received-not-placed"}},
		"polls, then rejects":        {sample.Bugs{PollsThenRejects: true}, []string{"received-not-placed"}},
		"find ignores fills":         {sample.Bugs{FindIgnoresFills: true}, []string{"forgotten-order"}},
		"close error is rejected":    {sample.Bugs{CloseErrorIsRejected: true}, []string{"close-answer-lost"}},
		"close is sent again":        {sample.Bugs{CloseSendsAgain: true}, []string{"close-answer-lost"}},
		"clock is never read again":  {sample.Bugs{ClockIsNeverRead: true}, []string{"clock"}},
		"stops are ioc":              {sample.Bugs{StopsAreIOC: true}, []string{"pending-orders"}},
		"stop loss by an amend":      {sample.Bugs{StopLossAmended: true}, []string{"stop-loss-with-order"}},
		"429 is an empty answer":     {sample.Bugs{TooManyIsNothing: true}, []string{"too-many-requests", "find-incomplete", "orders-incomplete"}},
		"a working part is final":    {sample.Bugs{RestingIsPartial: true}, []string{"fills-while-resting"}},
		"first page of fills":        {sample.Bugs{FirstPageOfFills: true}, []string{"many-fills"}},
		"unseen close is rejected":   {sample.Bugs{CloseUnseenRejected: true}, []string{"close-answer-lost"}},
		"unseen close again":         {sample.Bugs{CloseUnseenAgain: true}, []string{"close-answer-lost"}},
		"deals skip after 429":       {sample.Bugs{DealsSkipTooMany: true}, []string{"deals-incomplete"}},
		"position without a swap":    {sample.Bugs{PositionWithoutSwap: true}, []string{"market-order"}},
		"funding shares an id":       {sample.Bugs{OpsShareID: true}, []string{"balance-ops"}},
		"operation id is a place":    {sample.Bugs{OpsIDIsPlace: true}, []string{"balance-ops"}},
		"quote time is the call":     {sample.Bugs{QuoteTimeOfCall: true}, []string{"account"}},
		"cancel is always success":   {sample.Bugs{CancelIsFilled: true}, []string{"cancel-finished", "pending-orders"}},
	} {
		t.Run(name, func(t *testing.T) {
			for _, by := range m.by {
				i := slices.IndexFunc(testkit.Cases(), func(c testkit.Case) bool { return c.Name == by })
				if i < 0 {
					t.Fatalf("no case is named %s", by)
				}
				t.Run(by, func(t *testing.T) {
					t.Parallel()
					err := rig(m.bugs)(t).Check(t.Context(), testkit.Cases()[i])
					if err == nil {
						t.Error("the case did not see the mistake")
					}
					t.Log(err)
				})
			}
		})
	}
}

func TestCaseNames(t *testing.T) {
	seen := map[string]bool{}
	for _, c := range testkit.Cases() {
		if seen[c.Name] || c.Rule == "" {
			t.Errorf("case %q: twice or without a rule", c.Name)
		}
		seen[c.Name] = true
	}
}
