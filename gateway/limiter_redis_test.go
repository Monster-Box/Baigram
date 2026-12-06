package gateway

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisLimiterSharedAcrossInstances(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6380", DialTimeout: time.Second})
	defer rdb.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("redis 6380 not available: %v", err)
	}

	prefix := "baigram:test:limit"
	keys := []string{prefix + ":total", prefix + ":ip:127.0.0.1"}
	_ = rdb.Del(ctx, keys...).Err()
	t.Cleanup(func() { _ = rdb.Del(context.Background(), keys...).Err() })

	l1 := newLimiter(2, 10, discardLogger())
	l1.useRedis(rdb, prefix)
	l2 := newLimiter(2, 10, discardLogger())
	l2.useRedis(rdb, prefix)

	tok1, ok := l1.Acquire("127.0.0.1")
	if !ok {
		t.Fatal("first acquire should pass")
	}
	tok2, ok := l2.Acquire("127.0.0.1")
	if !ok {
		t.Fatal("second acquire on other instance should pass")
	}
	if _, ok := l1.Acquire("127.0.0.1"); ok {
		t.Fatal("third acquire should hit the shared per-ip limit")
	}

	if n := rdb.ZCard(ctx, keys[1]).Val(); n != 2 {
		t.Fatalf("redis per-ip card = %d, want 2", n)
	}
	if n := rdb.ZCard(ctx, keys[0]).Val(); n != 2 {
		t.Fatalf("redis total card = %d, want 2", n)
	}

	l1.Release("127.0.0.1", tok1)
	l2.Release("127.0.0.1", tok2)
	if n := rdb.ZCard(ctx, keys[0]).Val(); n != 0 {
		t.Fatalf("redis total card after release = %d, want 0", n)
	}
}
