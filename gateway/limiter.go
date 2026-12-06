package gateway

import (
	"net"
	"sync"
)

//limiter caps concurrent connections
type limiter struct {
	mu       sync.Mutex
	perIP    map[string]int
	total    int
	maxPerIP int//must int
	maxTotal int
}

func newLimiter(maxPerIP, maxTotal int) *limiter {
	if maxPerIP <= 0 {
		maxPerIP = defaultMaxConnsPerIP
	}
	if maxTotal <= 0 {
		maxTotal = defaultMaxTotalConns
	}
	return &limiter{
		perIP:    make(map[string]int),
		maxPerIP: maxPerIP,
		maxTotal: maxTotal,
	}
}

//takes one slot for ip
func (l *limiter) Acquire(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.maxTotal > 0 && l.total >= l.maxTotal {
		return false
	}
	if l.maxPerIP > 0 && l.perIP[ip] >= l.maxPerIP {
		return false
	}
	l.perIP[ip]++
	l.total++
	return true
}

//returns the slot taken by acq
func (l *limiter) Release(ip string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.total > 0 {
		l.total--
	}
	if n := l.perIP[ip]; n <= 1 {
		delete(l.perIP, ip)
	} else {
		l.perIP[ip] = n - 1
	}
}

//current admitted connections
func (l *limiter) Total() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.total
}

//ip admitted connections
func (l *limiter) Count(ip string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.perIP[ip]
}

func remoteIP(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	if host, _, err := net.SplitHostPort(addr.String()); err == nil {
		return host
	}
	return addr.String()
}
