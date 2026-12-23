package testkit

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Fault makes some requests go wrong. Before answers instead of the broker,
// which then never sees the request. After answers although the broker has
// done what was asked. A Fault with neither only waits.
type Fault struct {
	Method string // "" for any
	Path   string // the start of the path, "" for any
	Skip   int    // let this many matching requests through first
	Times  int    // then hit this many: 0 is one, below 0 all
	Before http.HandlerFunc
	After  http.HandlerFunc
	Delay  time.Duration // after the broker is done and before the answer
}

// Drop ends the connection without an answer.
func Drop(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }

// Status answers with an error of a proxy: a code and a body that is not the
// broker's.
func Status(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(code)
		_, _ = io.WriteString(w, "<html><body>"+http.StatusText(code)+"</body></html>")
	}
}

// Request is one request the server got.
type Request struct{ Method, Host, Path, Query string }

// Server is a broker's HTTP API with faults.
type Server struct {
	api  http.Handler
	addr string

	mu       sync.Mutex
	faults   []*Fault
	requests []Request
}

// NewServer serves api until the test ends.
func NewServer(tb testing.TB, api http.Handler) *Server {
	s := &Server{api: api}
	h := httptest.NewServer(s)
	tb.Cleanup(h.Close)
	s.addr = h.Listener.Addr().String()
	return s
}

// Transport sends every request to this server, whatever host and scheme it
// names, so a connector is tested with the addresses it uses at the broker.
func (s *Server) Transport() *http.Transport {
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", s.addr)
	}
	return &http.Transport{DialContext: dial, DialTLSContext: dial}
}

// Inject adds a fault. The first one that matches a request is used.
func (s *Server) Inject(f Fault) {
	if f.Times == 0 {
		f.Times = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = append(s.faults, &f)
}

// Heal removes every fault.
func (s *Server) Heal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = nil
}

// Requests returns what was asked so far.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// Count is the number of requests with this method and start of the path.
func (s *Server) Count(method, path string) int {
	n := 0
	for _, r := range s.Requests() {
		if r.Method == method && strings.HasPrefix(r.Path, path) {
			n++
		}
	}
	return n
}

func (s *Server) fault(r *http.Request) *Fault {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, Request{r.Method, r.Host, r.URL.Path, r.URL.RawQuery})
	for _, f := range s.faults {
		if f.Times == 0 || f.Method != "" && f.Method != r.Method || !strings.HasPrefix(r.URL.Path, f.Path) {
			continue
		}
		if f.Skip > 0 {
			f.Skip--
			continue
		}
		f.Times--
		return f
	}
	return nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f := s.fault(r)
	if f == nil {
		s.api.ServeHTTP(w, r)
		return
	}
	if f.Before != nil {
		f.Before(w, r)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	answer := httptest.NewRecorder()
	s.api.ServeHTTP(answer, r)
	select {
	case <-time.After(f.Delay):
	case <-r.Context().Done():
		return
	}
	if f.After != nil {
		f.After(w, r)
		return
	}
	for k, v := range answer.Header() {
		w.Header()[k] = v
	}
	w.WriteHeader(answer.Code)
	_, _ = w.Write(answer.Body.Bytes())
}
