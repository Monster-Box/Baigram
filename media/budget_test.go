package media

import (
	"context"
	"testing"
)

func TestBudgetGuard(t *testing.T) {
	total := int64(100)
	g := NewBudgetGuard(func(context.Context) (int64, error) { return total, nil }, 150)

	ok, err := g.Allow(40)
	if err != nil || !ok {
		t.Fatalf("first allow: %v %v", ok, err)
	}
	ok, err = g.Allow(20)
	if err != nil || ok {
		t.Fatalf("second allow should fail: %v %v", ok, err)
	}

	total = 200
	g.seen = g.seen.Add(-2 * budgetRefreshInterval)
	ok, err = g.Allow(1)
	if err != nil || ok {
		t.Fatalf("refreshed over budget: %v %v", ok, err)
	}
}

func TestMultiSpaceGuard(t *testing.T) {
	allow := fixedSpaceGuard{allow: true}
	deny := fixedSpaceGuard{allow: false}
	if ok, err := NewMultiSpaceGuard(allow, allow).Allow(1); err != nil || !ok {
		t.Fatalf("all allow: %v %v", ok, err)
	}
	if ok, err := NewMultiSpaceGuard(allow, deny).Allow(1); err != nil || ok {
		t.Fatalf("one denies: %v %v", ok, err)
	}
}
