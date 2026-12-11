package gateway

import (
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
)

type Metrics struct {
	ConnsActive       atomic.Int64
	ConnsTotal        atomic.Uint64
	HandshakesOK      atomic.Uint64
	HandshakesFail    atomic.Uint64
	RPCQueued         atomic.Uint64
	RPCQueueRejected  atomic.Uint64
	RPCRunning        atomic.Int64
	RPCCompleted      atomic.Uint64
	RPCFailed         atomic.Uint64
	RPCPanics         atomic.Uint64
	ReplayHits        atomic.Uint64
	ReplayMisses      atomic.Uint64
	InboundBudget     atomic.Uint64
	OutboundBudget    atomic.Uint64
	OutboundQueueFull atomic.Uint64
	AuthKeyNotFound   atomic.Uint64
	SessionTakeovers  atomic.Uint64
	DecodeErrors      atomic.Uint64
	HTTPRequests      atomic.Uint64
	HTTPErrors        atomic.Uint64
	Extra             func(io.Writer)
}

func NewMetrics() *Metrics { return &Metrics{} }

func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	lines := []struct {
		name  string
		value int64
	}{
		{"baigram_connections_active", m.ConnsActive.Load()},
		{"baigram_connections_total", int64(m.ConnsTotal.Load())},
		{"baigram_handshakes_ok_total", int64(m.HandshakesOK.Load())},
		{"baigram_handshakes_fail_total", int64(m.HandshakesFail.Load())},
		{"baigram_rpc_queued_total", int64(m.RPCQueued.Load())},
		{"baigram_rpc_queue_rejected_total", int64(m.RPCQueueRejected.Load())},
		{"baigram_rpc_running", m.RPCRunning.Load()},
		{"baigram_rpc_completed_total", int64(m.RPCCompleted.Load())},
		{"baigram_rpc_failed_total", int64(m.RPCFailed.Load())},
		{"baigram_rpc_panics_total", int64(m.RPCPanics.Load())},
		{"baigram_rpc_replay_hits_total", int64(m.ReplayHits.Load())},
		{"baigram_rpc_replay_misses_total", int64(m.ReplayMisses.Load())},
		{"baigram_inbound_budget_exceeded_total", int64(m.InboundBudget.Load())},
		{"baigram_outbound_budget_exceeded_total", int64(m.OutboundBudget.Load())},
		{"baigram_outbound_queue_full_total", int64(m.OutboundQueueFull.Load())},
		{"baigram_auth_key_not_found_total", int64(m.AuthKeyNotFound.Load())},
		{"baigram_session_takeovers_total", int64(m.SessionTakeovers.Load())},
		{"baigram_decode_errors_total", int64(m.DecodeErrors.Load())},
		{"baigram_http_requests_total", int64(m.HTTPRequests.Load())},
		{"baigram_http_errors_total", int64(m.HTTPErrors.Load())},
	}
	for _, line := range lines {
		_, _ = fmt.Fprintf(w, "%s %d\n", line.name, line.value)
	}
	if m.Extra != nil {
		m.Extra(w)
	}
}
