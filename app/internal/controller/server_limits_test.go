package controller

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"angryduck/internal/sharedtoken"
)

func TestServerRefusesWhatCantBeValid(t *testing.T) {
	reg := NewRegistry(time.Minute, time.Minute)
	srv := NewServer(reg, NewRanker(reg, 1, time.Minute, nil, false, false))
	srv.SetAuthMode(sharedtoken.Warn)
	h := srv.Handler()
	post := func(path string, body io.Reader) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, body))
		return w.Code
	}
	for body, want := range map[string]int{
		`{"image":"r.example.com/app:1"}`:                         http.StatusServiceUnavailable, // valid; no worker reports
		`{"image":"../../x:1"}`:                                   http.StatusBadRequest,
		`{"image":"r.example.com/app?x=1:1"}`:                     http.StatusBadRequest,
		`{"image":"` + strings.Repeat("a", maxPreheatBody) + `"}`: http.StatusBadRequest,
	} {
		if got := post("/webhook/preheat", strings.NewReader(body)); got != want {
			t.Errorf("preheat %.40s: %d, want %d", body, got, want)
		}
	}
	big := io.MultiReader(strings.NewReader(`{"node_id":"`), io.LimitReader(endless('a'), maxReportBody), strings.NewReader(`"}`))
	if got := post("/report", big); got != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized report: %d", got)
	}
}

type endless byte

func (e endless) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(e)
	}
	return len(p), nil
}

// Workers that announce a big report and stop sending don't keep the others
// out: their places are freed.
func TestStuckBigReportsDontBlockOthers(t *testing.T) {
	old := bigReadTimeout
	bigReadTimeout = 200 * time.Millisecond
	defer func() { bigReadTimeout = old }()
	reg := NewRegistry(time.Minute, time.Minute)
	srv := NewServer(reg, NewRanker(reg, 1, time.Minute, nil, false, false))
	srv.SetAuthMode(sharedtoken.Warn)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	for i := 0; i < bigReports; i++ {
		c, err := net.Dial("tcp", ts.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		fmt.Fprintf(c, "POST /report HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n{", 2*bigReport)
	}
	for len(srv.reading) < bigReports {
		time.Sleep(time.Millisecond)
	}
	body := `{"node_id":"w1","address":"w1:1","images":["r.example.com/` + strings.Repeat("a", bigReport) + `:1"]}`
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Post(ts.URL+"/report", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || reg.FreshCount() != 1 {
		t.Fatalf("status %d, %d workers", resp.StatusCode, reg.FreshCount())
	}
}
