package testkit_test

import (
	"net/http"
	"slices"
	"testing"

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
			TooMany:  sample.TooMany, Hosts: []string{sample.Host},
		}
		for _, p := range []string{"/time", "/account", "/instruments", "/positions", "/bars", "/open", "/history", "/fills", "/moves"} {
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
		"5xx is rejected":          {sample.Bugs{Error5xxIsRejected: true}, []string{"order-answer-lost", "order-request-lost", "order-bad-gateway", "order-server-error", "order-garbage", "order-slow", "close-answer-lost"}},
		"duplicate is rejected":    {sample.Bugs{DuplicateIsRejected: true}, []string{"duplicate-reference"}},
		"received is filled":       {sample.Bugs{ReceivedIsFilled: true}, []string{"received-not-placed", "refused-later", "partial-fill", "pending-orders"}},
		"retries":                  {sample.Bugs{Retries: true}, []string{"order-answer-lost", "order-request-lost", "order-bad-gateway", "close-answer-lost", "too-many-requests"}},
		"no reduce-only":           {sample.Bugs{NoReduceOnly: true}, []string{"close-never-opens"}},
		"close without look":       {sample.Bugs{CloseWithoutLook: true}, []string{"close-never-opens"}},
		"find swallows errors":     {sample.Bugs{FindSwallowsErrors: true}, []string{"find-incomplete", "filled-while-down"}},
		"find asks orders only":    {sample.Bugs{FindOnlyOrders: true}, []string{"forgotten-order", "market-order"}},
		"find covers everything":   {sample.Bugs{FindCoversEverything: true}, []string{"not-found"}},
		"first page only":          {sample.Bugs{FirstPageOnly: true}, []string{"pending-orders", "deals", "balance-ops"}},
		"orders always complete":   {sample.Bugs{OrdersAlwaysComplete: true}, []string{"orders-incomplete"}},
		"ignores withdraw":         {sample.Bugs{IgnoresWithdraw: true}, []string{"key-can-withdraw"}},
		"ignores hedge":            {sample.Bugs{IgnoresHedge: true}, []string{"account-mode"}},
		"drops the stop loss":      {sample.Bugs{DropsStopLoss: true}, []string{"market-order", "pending-orders", "stop-loss"}},
		"modify clears the other":  {sample.Bugs{ModifyClearsOther: true}, []string{"modify-position", "modify-order"}},
		"leaks a secret":           {sample.Bugs{LeaksSecret: true}, []string{"order-answer-lost", "outage"}},
		"another address":          {sample.Bugs{OtherAddress: true}, []string{"account", "deals"}},
		"own clock":                {sample.Bugs{OwnClock: true}, []string{"clock"}},
		"refused login is error":   {sample.Bugs{LoginRefusedIsError: true}, []string{"login-refused"}},
		"ignores the deadline":     {sample.Bugs{NoContext: true}, []string{"order-slow"}},
		"deals without profit":     {sample.Bugs{DealsWithoutProfit: true}, []string{"market-order", "close", "deals"}},
		"deals skip after error":   {sample.Bugs{ForgetsCursor: true}, []string{"deals-incomplete"}},
		"forming bar":              {sample.Bugs{FormingBar: true}, []string{"bars"}},
		"429 is any error":         {sample.Bugs{NoRateLimit: true}, []string{"too-many-requests"}},
		"garbage is empty":         {sample.Bugs{GarbageIsEmpty: true}, []string{"outage"}},
		"partial is filled":        {sample.Bugs{PartialIsFilled: true}, []string{"partial-fill"}},
		"fee with the wrong sign":  {sample.Bugs{FeeSign: true}, []string{"deals"}},
		"connected after the end":  {sample.Bugs{StaysConnected: true}, []string{"disconnect"}},
		"cancel is always success": {sample.Bugs{CancelIsFilled: true}, []string{"cancel-finished", "pending-orders"}},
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
