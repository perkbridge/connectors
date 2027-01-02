package venue

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connector-go/connector/stream"
)

const (
	// recvWindow is how old a request may be when Bybit gets it. An order that
	// is stuck on the way for longer is refused, well before the platform gives
	// up waiting for the answer.
	recvWindow = "5000"
	maxAnswer  = 16 << 20
	maxPages   = 200
	// banned is how long Bybit shuts out an address that asked too often.
	banned = 10 * time.Minute
)

// client signs and sends the requests of one login.
type client struct {
	http   *http.Client
	base   string
	key    connector.Secret
	secret connector.Secret
	pace   *pacer
	log    *ledger
	fills  fillMemory
	prices *priceFeed
	// streamHTTP is how a test reaches the streams; nil is the account's proxy.
	streamHTTP *http.Client
	// posted counts the requests that change something, when one is sent and
	// again when it is over.
	posted atomic.Int64
	// created counts only those that send or move an order, which can trade at once.
	created atomic.Int64

	mu     sync.Mutex
	offset time.Duration // Bybit's clock minus ours
	feeds  []*stream.Stream
	ended  bool
}

// end stops what runs in the background for this login.
func (c *client) end() {
	c.hush()
	c.log.stop()
}

// hush ends the streams for good.
func (c *client) hush() {
	c.mu.Lock()
	c.ended = true
	feeds := c.feeds
	c.feeds = nil
	c.mu.Unlock()
	for _, s := range feeds {
		s.Close()
	}
}

// apiError is an answer with a code of Bybit's.
type apiError struct {
	code int
	text string
}

func (e *apiError) Error() string { return fmt.Sprintf("Bybit %d: %s", e.code, e.text) }

func coded(err error, codes ...int) bool {
	var e *apiError
	return errors.As(err, &e) && slices.Contains(codes, e.code)
}

// refusal returns the error when Bybit said for certain that it did not do what
// was asked. Every code that is not known to mean that is unclear, such as
// 10000 (timeout), 10016 (internal error), 110079 (being processed) and
// 110072 and 110030 (the reference exists: the order may be ours). 10006 is a request that
// was one too many.
func refusal(err error) *apiError {
	var e *apiError
	if !errors.As(err, &e) {
		return nil
	}
	validation := e.code >= 110001 && e.code <= 110199 && e.code != 110072 && e.code != 110030 && e.code != 110079
	if validation || slices.Contains([]int{10001, 10002, 10003, 10004, 10005, 10006, 10007, 10008, 10009, 10010, 10017, 10024, 10027, 10028, 10029, 33004}, e.code) {
		return e
	}
	return nil
}

// loginRefused says that the key does not work, or not from this server.
func loginRefused(err error) bool {
	return coded(err, 10003, 10004, 10005, 10007, 10008, 10009, 10010, 33004)
}

// notChanged says that the order or the position has these values already.
func notChanged(err error) bool {
	var e *apiError
	if !errors.As(err, &e) {
		return false
	}
	text := strings.ToLower(e.text)
	return e.code == 34040 || e.code == 10001 && (strings.Contains(text, "not modified") || strings.Contains(text, "remains unchanged"))
}

type urgentKey struct{}

// urgent marks the requests of an order: they do not wait behind reads.
func urgent(ctx context.Context) context.Context { return context.WithValue(ctx, urgentKey{}, true) }

// get reads, and asks once more when Bybit refused the time of the request: its
// answer corrected our clock.
func (c *client) get(ctx context.Context, path string, q url.Values, out any) error {
	err := c.call(ctx, http.MethodGet, path, q.Encode(), nil, out)
	if coded(err, 10002) {
		err = c.call(ctx, http.MethodGet, path, q.Encode(), nil, out)
	}
	return err
}

func (c *client) post(ctx context.Context, path string, body, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	c.posted.Add(1)
	defer c.posted.Add(1)
	if path == pathCreate || path == pathAmend {
		c.created.Add(1)
		defer c.created.Add(1)
	}
	return c.call(ctx, http.MethodPost, path, "", b, out)
}

// call sends one request, once. An error that is no [apiError] leaves open what
// Bybit did.
func (c *client) call(ctx context.Context, method, path, query string, body []byte, out any) error {
	if err := c.pace.wait(ctx); err != nil {
		return err
	}
	address := c.base + path
	if query != "" {
		address += "?" + query
	}
	req, err := http.NewRequestWithContext(ctx, method, address, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	} else {
		req.Body = http.NoBody // Bybit refuses a GET with a body
	}
	if !strings.HasPrefix(path, "/v5/market/") {
		at := strconv.FormatInt(c.now().UnixMilli(), 10)
		mac := hmac.New(sha256.New, c.secret.Bytes())
		_, _ = io.WriteString(mac, at+c.key.Reveal()+recvWindow+query+string(body))
		req.Header.Set("X-BAPI-API-KEY", c.key.Reveal())
		req.Header.Set("X-BAPI-TIMESTAMP", at)
		req.Header.Set("X-BAPI-RECV-WINDOW", recvWindow)
		req.Header.Set("X-BAPI-SIGN", hex.EncodeToString(mac.Sum(nil)))
	}
	sent := time.Now()
	res, err := c.http.Do(req)
	if err != nil {
		var u *url.Error
		if errors.As(err, &u) {
			err = u.Err // the address adds nothing
		}
		return fmt.Errorf("%s: %w", path, err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxAnswer+1))
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if res.StatusCode != http.StatusOK {
		switch {
		case res.StatusCode == http.StatusTooManyRequests:
			return limited(ctx, c.reset(res))
		case res.StatusCode == http.StatusForbidden && bytes.Contains(bytes.ToLower(data), []byte("too frequent")):
			return limited(ctx, banned)
		case res.StatusCode == http.StatusForbidden:
			return fmt.Errorf("%s: Bybit refuses this server (HTTP 403): it does not serve every country, and an address that asked too often is shut out for 10 minutes", path)
		}
		return fmt.Errorf("%s: HTTP %d", path, res.StatusCode)
	}
	var e struct {
		RetCode *int
		RetMsg  string
		Result  json.RawMessage
		Time    json.Number
	}
	if len(data) > maxAnswer {
		return fmt.Errorf("%s: the answer is too long", path)
	}
	if err := json.Unmarshal(data, &e); err != nil || e.RetCode == nil {
		return fmt.Errorf("%s: the answer cannot be read", path)
	}
	if ms, err := e.Time.Int64(); err == nil && ms > 0 {
		c.sync(sent, time.UnixMilli(ms))
	}
	switch *e.RetCode {
	case 0:
	case 10006, 10018:
		err := limited(ctx, c.reset(res))
		if method == http.MethodPost {
			err = &apiError{*e.RetCode, e.RetMsg} // the reader of a list needs the pause, an order the refusal
		}
		return err
	default:
		return &apiError{*e.RetCode, e.RetMsg}
	}
	if out != nil {
		if err := json.Unmarshal(e.Result, out); err != nil {
			return fmt.Errorf("%s: the answer cannot be read: %w", path, err)
		}
	}
	return nil
}

func limited(ctx context.Context, d time.Duration) error {
	connector.NoteRateLimited(ctx, d)
	return &connector.RateLimitedError{RetryAfter: d}
}

// reset is how long until the limit ends, at least a second.
func (c *client) reset(res *http.Response) time.Duration {
	ms, err := strconv.ParseInt(res.Header.Get("X-Bapi-Limit-Reset-Timestamp"), 10, 64)
	if err != nil {
		return time.Second
	}
	return min(max(time.UnixMilli(ms).Sub(c.now()), time.Second), banned)
}

// now is the time of Bybit's clock.
func (c *client) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Add(c.offset)
}

// sync corrects our idea of Bybit's clock when an answer proves it wrong: the
// answer was written at some moment between sent and now.
func (c *client) sync(sent, theirs time.Time) {
	half := time.Since(sent) / 2
	offset := theirs.Sub(sent.Add(half))
	c.mu.Lock()
	defer c.mu.Unlock()
	if (offset - c.offset).Abs() > half+time.Millisecond {
		c.offset = offset
	}
}

// pages reads a whole list. Bybit also gives a cursor with the last page; the
// page after it is empty. Nothing says that a short page is the last one.
func pages[T any](ctx context.Context, c *client, path string, q url.Values) ([]T, error) {
	all, more, err := somePages[T](ctx, c, path, q, maxPages)
	if err == nil && more {
		return nil, fmt.Errorf("%s: more than %d pages", path, maxPages)
	}
	return all, err
}

func firstPage[T any](ctx context.Context, c *client, path string, q url.Values) ([]T, error) {
	all, _, err := somePages[T](ctx, c, path, q, 1)
	return all, err
}

func somePages[T any](ctx context.Context, c *client, path string, q url.Values, limit int) (all []T, more bool, err error) {
	q = url.Values(http.Header(q).Clone())
	for range limit {
		var p struct {
			List           []T
			NextPageCursor string
		}
		if err := c.get(ctx, path, q, &p); err != nil {
			return nil, false, err
		}
		all = append(all, p.List...)
		if p.NextPageCursor == "" || len(p.List) == 0 {
			return all, false, nil
		}
		// It comes encoded for a query already.
		next, err := url.PathUnescape(p.NextPageCursor)
		if err != nil {
			next = p.NextPageCursor
		}
		if next == q.Get("cursor") {
			return nil, false, fmt.Errorf("%s: the same page came twice", path)
		}
		q.Set("cursor", next)
	}
	return all, true, nil
}

// pacer spreads requests to a number per second. An urgent one never waits, and
// the others make up for it.
type pacer struct {
	mu    sync.Mutex
	every time.Duration
	next  time.Time
}

func newPacer(perSecond int) *pacer {
	if perSecond < 1 {
		perSecond = 10
	}
	return &pacer{every: time.Second / time.Duration(perSecond)}
}

func (p *pacer) wait(ctx context.Context) error {
	p.mu.Lock()
	now := time.Now()
	if quiet := now.Add(-time.Second / 2); p.next.Before(quiet) {
		p.next = quiet
	}
	d := p.next.Sub(now)
	p.next = p.next.Add(p.every)
	p.mu.Unlock()
	if d <= 0 || ctx.Value(urgentKey{}) != nil {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// num is a number of Bybit's: a text, and empty when there is none.
type num struct {
	connector.Decimal
	set bool
}

func (n *num) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" {
		*n = num{}
		return nil
	}
	d, err := connector.ParseDecimal(s)
	*n = num{d, err == nil}
	return err
}

// price returns nil for "none", which Bybit writes as nothing or as zero.
func (n num) price() *connector.Decimal {
	if n.IsZero() {
		return nil
	}
	return &n.Decimal
}

// millis is a time in milliseconds; none is the zero time.
type millis struct{ time.Time }

func (m *millis) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" || s == "0" {
		*m = millis{}
		return nil
	}
	ms, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return errors.New("a time is not a number")
	}
	m.Time = time.UnixMilli(ms).UTC()
	return nil
}

func ms(t time.Time) string { return strconv.FormatInt(t.UnixMilli(), 10) }

// minus is a - b, exact: Bybit's numbers have at most 18 decimals.
// It has no zeros at the end: the platform reads at most 8 decimals.
func minus(a, b connector.Decimal) (connector.Decimal, error) {
	r := a.Rat()
	return connector.ParseDecimal(strings.TrimSuffix(strings.TrimRight(r.Sub(r, b.Rat()).FloatString(18), "0"), "."))
}

// money is an amount for the platform, which reads at most 8 decimals; Bybit
// can give more.
func (n num) money() connector.Decimal {
	if _, frac, _ := strings.Cut(n.String(), "."); len(frac) <= 8 {
		return n.Decimal
	}
	d, err := connector.DecimalFromRat(n.Rat(), 8)
	if err != nil { // more digits than a decimal can have
		return n.Decimal
	}
	return d
}
