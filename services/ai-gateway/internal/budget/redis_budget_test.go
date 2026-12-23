// redis_budget_test.go — UNIT tests for the budget store's PURE branches.
//
// These run WITHOUT Redis: the UNLIMITED (budget=0) short-circuits and the refill-rate
// derivation. The Lua scripts are tested against a real Redis in reserve_test.go, and
// the budget as a team sees it in gateway_budget_test.go.
package budget

import (
	"context"
	"testing"

	"github.com/abd-ulbasit/forgepoint/services/ai-gateway/internal/domain"
)

func TestUnlimitedBudgetNeverBlocks(t *testing.T) {
	t.Parallel()
	// Budget 0 = unlimited: Reserve/Settle/Usage all short-circuit BEFORE touching Redis
	// (rdb is nil here, which would panic if any path dialed it — proving they don't).
	b := NewRedisBudget(nil, Config{Budget: 0})

	r, ok, err := b.Reserve(context.Background(), "team-a", 10, 500)
	if err != nil || !ok || r.MaxOutput != 500 || r.ID != "" {
		t.Fatalf("unlimited Reserve = (%+v, %v, %v), want 500 output, no hold", r, ok, err)
	}
	if err := b.Settle(context.Background(), r, 12345); err != nil {
		t.Fatalf("unlimited Settle: %v", err)
	}

	consumed, budget, err := b.Usage(context.Background(), "team-a")
	if err != nil || consumed != 0 || budget != 0 {
		t.Fatalf("unlimited Usage = (%d, %d, %v), want (0, 0, nil)", consumed, budget, err)
	}
}

func TestRefillRateDerivedFromWindow(t *testing.T) {
	t.Parallel()
	// budget 3600 over a 3600s window → exactly 1 token/sec refill.
	b := NewRedisBudget(nil, Config{Budget: 3600, WindowSeconds: 3600})
	if b.ratePerSec != 1.0 {
		t.Fatalf("ratePerSec = %v, want 1.0", b.ratePerSec)
	}
	// A zero/negative window falls back to the 1h default.
	b2 := NewRedisBudget(nil, Config{Budget: 7200, WindowSeconds: 0})
	if b2.ratePerSec != 2.0 { // 7200 / 3600 default window = 2 tokens/sec.
		t.Fatalf("default-window ratePerSec = %v, want 2.0", b2.ratePerSec)
	}
}

func TestReleaseWithoutHoldIsNoop(t *testing.T) {
	t.Parallel()
	// Nothing was held and nothing was used: Redis is not touched (rdb nil → no panic).
	b := NewRedisBudget(nil, Config{Budget: 1000, WindowSeconds: 3600})
	if err := b.Settle(context.Background(), domain.Reservation{Team: "team-a"}, 0); err != nil {
		t.Fatalf("Settle(0) without a hold: %v", err)
	}
}
