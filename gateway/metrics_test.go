package gateway

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsHandler(t *testing.T) {
	m := NewMetrics()
	m.ConnsActive.Add(2)
	m.RPCPanics.Add(1)
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"baigram_connections_active 2",
		"baigram_rpc_panics_total 1",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}
}

func TestOutboundBudget(t *testing.T) {
	b := newOutboundBudget(10, 5)
	if !b.reserve(laneBulk, 10) {
		t.Fatal("bulk reserve failed")
	}
	if b.reserve(laneBulk, 1) {
		t.Fatal("bulk reserve should exceed the budget")
	}
	if !b.reserve(laneControl, 5) {
		t.Fatal("control reserve failed")
	}
	if b.reserve(laneControl, 1) {
		t.Fatal("control reserve should exceed the budget")
	}
	b.release(laneBulk, 10)
	if !b.reserve(laneBulk, 10) {
		t.Fatal("bulk reserve after release failed")
	}
}
