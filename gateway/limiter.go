package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const limitLeaseTTL = 30 * time.Minute

const acquireLimitLua = `
local now = tonumber(ARGV[1])
local cutoff = tonumber(ARGV[2])
local token = ARGV[3]
local maxTotal = tonumber(ARGV[4])
local maxPerIP = tonumber(ARGV[5])
local ttl = tonumber(ARGV[6])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', cutoff)
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', cutoff)
if maxTotal > 0 and redis.call('ZCARD', KEYS[1]) >= maxTotal then return 0 end
if maxPerIP > 0 and redis.call('ZCARD', KEYS[2]) >= maxPerIP then return 0 end
redis.call('ZADD', KEYS[1], now, token)
redis.call('ZADD', KEYS[2], now, token)
redis.call('EXPIRE', KEYS[1], ttl)
redis.call('EXPIRE', KEYS[2], ttl)
return 1
`

//releaseLimitLua removes
const releaseLimitLua = `
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
`

const renewLimitLua = `
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[1], ARGV[2])
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('EXPIRE', KEYS[2], ARGV[3])
return 1
`


type limiter struct {
	mu       sync.Mutex
	perIP    map[string]int
	total    int
	maxPerIP int
	maxTotal int

	redis     *redis.Client
	keyPrefix string
	acquire   *redis.Script
	release   *redis.Script
	renew     *redis.Script
	log       *slog.Logger
}

func newLimiter(maxPerIP, maxTotal int, log *slog.Logger) *limiter {
	if maxPerIP <= 0 {
		maxPerIP = defaultMaxConnsPerIP
	}
	if maxTotal <= 0 {
		maxTotal = defaultMaxTotalConns
	}
	if log == nil {
		log = slog.Default()
	}
	return &limiter{
		perIP:    make(map[string]int),
		maxPerIP: maxPerIP,
		maxTotal: maxTotal,
		log:      log,
	}
}

// useRedis attaches the sharedredis client
func (l *limiter) useRedis(rdb *redis.Client, prefix string) {
	if rdb == nil {
		return //no redis
	}
	if prefix == "" {
		prefix = "baigram:limit"
	}
	l.redis = rdb
	l.keyPrefix = prefix
	l.acquire = redis.NewScript(acquireLimitLua)
	l.release = redis.NewScript(releaseLimitLua)
	l.renew = redis.NewScript(renewLimitLua)
}

func newLimitToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(b[:])
}

//takes one slot for ip
func (l *limiter) Acquire(ip string) (string, bool) {
	token := newLimitToken()
	if l.redis != nil && !l.redisAcquire(ip, token) {
		return "", false
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.maxTotal > 0 && l.total >= l.maxTotal {
		l.redisRelease(ip, token)
		return "", false
	}
	if l.maxPerIP > 0 && l.perIP[ip] >= l.maxPerIP {
		l.redisRelease(ip, token)
		return "", false
	}
	l.perIP[ip]++
	l.total++
	return token, true
}

//returns the slot taken by Acquire
func (l *limiter) Release(ip, token string) {
	l.mu.Lock()
	if l.total > 0 {
		l.total--
	}
	if n := l.perIP[ip]; n <= 1 {
		delete(l.perIP, ip)
	} else {
		l.perIP[ip] = n - 1
	}
	l.mu.Unlock()

	if token != "" {
		l.redisRelease(ip, token)
	}
}

func (l *limiter) Touch(ip, token string) {
	if l.redis == nil || token == "" || l.renew == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	totalKey, ipKey := l.keys(ip)
	now := time.Now().Unix()
	if err := l.renew.Run(ctx, l.redis, []string{totalKey, ipKey},
		now, token, int(limitLeaseTTL/time.Second)).Err(); err != nil {
		l.log.Warn("gateway: redis limiter renew", "err", err)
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

func (l *limiter) keys(ip string) (string, string) {
	return l.keyPrefix + ":total", l.keyPrefix + ":ip:" + ip
}

func (l *limiter) redisAcquire(ip, token string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	totalKey, ipKey := l.keys(ip)
	now := time.Now().Unix()
	cutoff := now - int64(limitLeaseTTL/time.Second)
	v, err := l.acquire.Run(ctx, l.redis, []string{totalKey, ipKey},
		now, cutoff, token, l.maxTotal, l.maxPerIP, int(limitLeaseTTL/time.Second)).Int()
	if err != nil {
		l.log.Warn("gateway: redis limiter acquire", "err", err)
		return true
	}
	return v == 1
}

func (l *limiter) redisRelease(ip, token string) {
	if l.redis == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	totalKey, ipKey := l.keys(ip)
	if err := l.release.Run(ctx, l.redis, []string{totalKey, ipKey}, token).Err(); err != nil {
		l.log.Warn("gateway: redis limiter release", "err", err)
	}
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
