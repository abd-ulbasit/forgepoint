// reserve_test.go: the Lua scripts against a REAL Redis (testcontainers). Their whole
// point is atomicity on the server, which a fake cannot show.
package budget

import (
	"context"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/abd-ulbasit/forgepoint/pkg/testutil"
	"github.com/abd-ulbasit/forgepoint/services/ai-gateway/internal/domain"
)

const (
	team = "team-a"
	// slow makes the refill too small to matter: 1,000 tokens over 1,000,000 seconds.
	slow = 1_000_000
)

// stores returns n stores on one Redis, each with its own client, as n replicas have.
func stores(t *testing.T, n int, cfg Config) []*RedisBudget {
	t.Helper()
	opts, err := goredis.ParseURL(testutil.StartRedis(t))
	if err != nil {
		t.Fatalf("parse redis url: %v", err)
	}
	out := make([]*RedisBudget, n)
	for i := range out {
		rdb := goredis.NewClient(opts)
		t.Cleanup(func() { _ = rdb.Close() })
		out[i] = NewRedisBudget(rdb, cfg)
	}
	return out
}

func mustReserve(t *testing.T, b *RedisBudget, prompt, output int64) domain.Reservation {
	t.Helper()
	r, ok, err := b.Reserve(context.Background(), team, prompt, output)
	if err != nil || !ok {
		t.Fatalf("Reserve(%d, %d) = %v, %v, want a hold", prompt, output, ok, err)
	}
	return r
}

func mustSettle(t *testing.T, b *RedisBudget, r domain.Reservation, used int64) {
	t.Helper()
	if err := b.Settle(context.Background(), r, used); err != nil {
		t.Fatalf("Settle(%d): %v", used, err)
	}
}

// balance reads what is left, which may be below zero.
func balance(t *testing.T, b *RedisBudget) int64 {
	t.Helper()
	n, err := b.run(context.Background(), peek, []string{teamPrefix + team})
	if err != nil {
		t.Fatalf("peek: %v", err)
	}
	return n
}

func TestReserve_FiftyAtOnceOnTwoReplicas(t *testing.T) {
	t.Parallel()
	bs := stores(t, 2, Config{Budget: 1000, WindowSeconds: slow})

	var mu sync.Mutex
	var held, granted int64
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, ok, err := bs[i%2].Reserve(context.Background(), team, 10, 290)
			if err != nil {
				t.Errorf("reserve: %v", err)
				return
			}
			if ok {
				mu.Lock()
				defer mu.Unlock()
				granted++
				held += 10 + r.MaxOutput
			}
		}()
	}
	wg.Wait()
	// Three requests of 300 fit whole, and the fourth gets the last 100.
	if held != 1000 || granted != 4 {
		t.Errorf("%d requests hold %d tokens, want 4 holding exactly the budget of 1000", granted, held)
	}
	if left := balance(t, bs[0]); left != 0 {
		t.Errorf("balance = %d, want 0", left)
	}
}

// THE INVARIANT under load: while nobody uses more than was reserved, the tokens spent
// never exceed the budget plus the refill, whatever mix of full answers, short answers
// and releases runs on two replicas.
func TestReserve_SpendNeverExceedsBudgetPlusRefill(t *testing.T) {
	t.Parallel()
	const teamBudget, window = 2000, 20 // refills 100 tokens per second
	bs := stores(t, 2, Config{Budget: teamBudget, WindowSeconds: window})
	ctx := context.Background()

	began := time.Now()
	var mu sync.Mutex
	var spent int64
	refused := 0
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				r, ok, err := bs[i%2].Reserve(ctx, team, 5, 1+rand.Int64N(200))
				if err != nil {
					t.Errorf("reserve: %v", err)
					return
				}
				if !ok {
					mu.Lock()
					refused++
					mu.Unlock()
					continue
				}
				used := rand.Int64N(5 + r.MaxOutput + 1) // 0 is a release
				mu.Lock()
				spent += used
				mu.Unlock()
				// Settle on the other replica's client, and twice, as a retry would.
				for range 2 {
					if err := bs[(i+1)%2].Settle(ctx, r, used); err != nil {
						t.Errorf("settle: %v", err)
					}
				}
			}
		}()
	}
	wg.Wait()
	refill := int64(time.Since(began).Seconds()*teamBudget/window) + 1
	t.Logf("spent=%d refused=%d budget=%d refill<=%d", spent, refused, teamBudget, refill)
	if spent > teamBudget+refill {
		t.Errorf("spent %d, want at most %d + %d", spent, teamBudget, refill)
	}
	if refused == 0 {
		t.Error("nothing was refused, so the test never reached the limit")
	}
}

func TestSettle(t *testing.T) {
	t.Parallel()
	b := stores(t, 1, Config{Budget: 1000, WindowSeconds: slow})[0]
	ctx := context.Background()

	steps := []struct {
		name string
		do   func()
		want int64 // balance after the step
	}{
		{"the rest comes back", func() { mustSettle(t, b, mustReserve(t, b, 10, 490), 120) }, 880},
		{"a release gives everything back", func() { mustSettle(t, b, mustReserve(t, b, 10, 490), 0) }, 880},
		{"settling twice changes nothing", func() {
			r := mustReserve(t, b, 10, 490)
			mustSettle(t, b, r, 80)
			mustSettle(t, b, r, 80)
			mustSettle(t, b, r, 0)
		}, 800},
		{"unconfirmed and never held: the use is charged in full, once", func() {
			r := domain.Reservation{ID: "never-held", Team: team, Unconfirmed: true}
			mustSettle(t, b, r, 50)
			mustSettle(t, b, r, 50)
		}, 750},
		{"the limit is lowered to what is left", func() {
			r := mustReserve(t, b, 10, 5000)
			if r.MaxOutput != 740 {
				t.Errorf("granted %d output tokens, want 740", r.MaxOutput)
			}
			if _, ok, _ := b.Reserve(ctx, team, 10, 1); ok {
				t.Error("a second request got through an empty budget")
			}
			mustSettle(t, b, r, 700)
		}, 50},
		{"a refusal holds nothing", func() {
			if _, ok, err := b.Reserve(ctx, team, 50, 100); ok || err != nil {
				t.Errorf("Reserve = %v, %v, want a refusal: the prompt alone takes all 50", ok, err)
			}
		}, 50},
		{"more than the hold is charged, below zero if need be", func() {
			mustSettle(t, b, mustReserve(t, b, 10, 40), 90)
		}, -40},
		{"nothing is served below zero", func() {
			if _, ok, err := b.Reserve(ctx, team, 0, 1); ok || err != nil {
				t.Errorf("Reserve = %v, %v, want a refusal", ok, err)
			}
		}, -40},
	}
	for _, s := range steps {
		s.do()
		if got := balance(t, b); got != s.want {
			t.Fatalf("%s: balance = %d, want %d", s.name, got, s.want)
		}
	}
	// GetUsage never reports a negative remainder: consumed is what went out.
	consumed, total, err := b.Usage(ctx, team)
	if err != nil || consumed != 1040 || total != 1000 {
		t.Errorf("Usage = %d, %d, %v, want 1040, 1000", consumed, total, err)
	}
}

// go-redis sends a script again when the reply timed out, although it may have run.
func TestReserve_RepeatedCallHoldsOnce(t *testing.T) {
	t.Parallel()
	b := stores(t, 1, Config{Budget: 1000, WindowSeconds: slow})[0]
	keys := []string{teamPrefix + team, holdPrefix + "same-request"}
	for range 2 {
		got, err := b.run(context.Background(), reserve, keys, 10, 300)
		if err != nil || got != 300 {
			t.Fatalf("reserve = %d, %v, want 300", got, err)
		}
	}
	if left := balance(t, b); left != 690 {
		t.Errorf("balance = %d, want 690 (held once)", left)
	}
}

// A gateway that dies between Reserve and Settle never settles. The tokens come back
// with the refill, within one window, and the hold key goes away by itself.
func TestReserve_CrashedGatewayLosesNothingForEver(t *testing.T) {
	t.Parallel()
	b := stores(t, 1, Config{Budget: 1000, WindowSeconds: 2})[0]
	ctx := context.Background()

	r := mustReserve(t, b, 10, 990)
	if _, ok, _ := b.Reserve(ctx, team, 900, 50); ok {
		t.Fatal("the budget is fully held, a second request must be refused")
	}
	ttl, err := b.rdb.PTTL(ctx, holdPrefix+r.ID).Result()
	if err != nil || ttl <= 0 || ttl > b.ttl {
		t.Errorf("hold key TTL = %v, %v, want one that ends by %v", ttl, err, b.ttl)
	}
	time.Sleep(2100 * time.Millisecond)
	if left := balance(t, b); left != 1000 {
		t.Errorf("balance one window after the crash = %d, want 1000", left)
	}
	// Even if the gateway was only slow, a late settle cannot lift the bucket over its cap.
	mustSettle(t, b, r, 0)
	if left := balance(t, b); left != 1000 {
		t.Errorf("balance after a late release = %d, want 1000", left)
	}
}
