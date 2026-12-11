package media

import (
	"context"
	"sync"
	"time"
)

type UsageFunc func(context.Context) (int64, error)

const budgetRefreshInterval = 30 * time.Second

type budgetGuard struct {
	usage UsageFunc
	max   int64
	ttl   time.Duration

	mu    sync.Mutex
	total int64
	seen  time.Time
}

func NewBudgetGuard(usage UsageFunc, max int64) *budgetGuard {
	return &budgetGuard{usage: usage, max: max, ttl: budgetRefreshInterval}
}

func (g *budgetGuard) Allow(additional int64) (bool, error) {
	if g.max <= 0 {
		return true, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if time.Since(g.seen) >= g.ttl {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		total, err := g.usage(ctx)
		cancel()
		if err == nil {
			g.total, g.seen = total, time.Now()
		}
	}
	if g.total+additional > g.max {
		return false, nil
	}
	g.total += additional
	return true, nil
}

type multiGuard struct {
	guards []SpaceGuard
}

func NewMultiSpaceGuard(guards ...SpaceGuard) SpaceGuard {
	return &multiGuard{guards: guards}
}

func (m *multiGuard) Allow(additional int64) (bool, error) {
	for _, g := range m.guards {
		ok, err := g.Allow(additional)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}
