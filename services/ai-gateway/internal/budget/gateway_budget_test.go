// gateway_budget_test.go: the token budget as a team sees it. The real domain
// service runs over the real Redis store, so these tests check what a team can SPEND,
// not how one store method behaves. They use only the constructors and the public
// service API, so the same file also runs on the code from before reservations.
package budget_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/abd-ulbasit/forgepoint/pkg/testutil"
	"github.com/abd-ulbasit/forgepoint/services/ai-gateway/internal/budget"
	"github.com/abd-ulbasit/forgepoint/services/ai-gateway/internal/domain"
	"github.com/abd-ulbasit/forgepoint/services/ai-gateway/internal/usage"
)

// slowWindow makes the refill too small to matter during a test: a budget of 1,000
// tokens over this window comes back at 0.001 tokens per second.
const slowWindow = 1_000_000

// scriptedProvider answers with `pieces` pieces of one word each, or with fewer when
// the request's output limit is lower. It reports promptTokens and the number of
// pieces it sent as its own count.
type scriptedProvider struct {
	promptTokens int32
	pieces       int
	dieAfter     int           // > 0: close the stream with no final frame after this many pieces
	entered      func()        // called when a request reaches the provider
	hold         chan struct{} // when set, answer only after this is closed
	spent        atomic.Int64  // tokens this provider really used
}

func (p *scriptedProvider) Kind() domain.ProviderKind { return domain.ProviderKindOllama }
func (p *scriptedProvider) Models() []string          { return nil }

func (p *scriptedProvider) Chat(ctx context.Context, req domain.ChatRequest) (<-chan domain.Delta, error) {
	if p.entered != nil {
		p.entered()
	}
	n := p.pieces
	if req.MaxTokens > 0 && int(req.MaxTokens) < n {
		n = int(req.MaxTokens)
	}
	out := make(chan domain.Delta)
	go func() {
		defer close(out)
		if p.hold != nil {
			<-p.hold
		}
		p.spent.Add(int64(p.promptTokens))
		for i := 0; i < n; i++ {
			if p.dieAfter > 0 && i == p.dieAfter {
				return
			}
			select {
			case <-ctx.Done():
				return
			case out <- domain.Delta{Text: "tok "}:
				p.spent.Add(1)
			}
		}
		select {
		case <-ctx.Done():
		case out <- domain.Delta{
			Done:         true,
			FinishReason: domain.FinishReasonStop,
			Usage:        domain.TokenUsage{PromptTokens: p.promptTokens, CompletionTokens: int32(n)},
		}:
		}
	}()
	return out, nil
}

// newReplica builds one gateway with its own Redis client, as one pod has.
func newReplica(t *testing.T, addr string, tokens int64, p domain.Provider) domain.GatewayService {
	t.Helper()
	opts, err := goredis.ParseURL(addr)
	if err != nil {
		t.Fatalf("parse redis url: %v", err)
	}
	rdb := goredis.NewClient(opts)
	t.Cleanup(func() { _ = rdb.Close() })
	return domain.NewGatewayService(domain.ServiceDeps{
		Providers: domain.NewProviderRegistry(p),
		Breakers:  domain.NewBreakerRegistry(domain.BreakerTuning{}, time.Now),
		Budget:    budget.NewRedisBudget(rdb, budget.Config{Budget: tokens, WindowSeconds: slowWindow}),
		Usage:     usage.NewRedisUsage(rdb, usage.Config{}),
	})
}

func hello(maxTokens int32) domain.ChatRequest {
	return domain.ChatRequest{
		MaxTokens: maxTokens,
		Messages:  []domain.Message{{Role: domain.RoleUser, Content: "hello"}},
	}
}

// THE INVARIANT: with every maximum respected, the tokens a team spends never exceed
// its budget plus what was refilled meanwhile, however many requests arrive at once
// and whichever replica they land on.
func TestSimultaneousRequestsNeverSpendMoreThanTheBudget(t *testing.T) {
	t.Parallel()
	const (
		teamBudget = 1000
		requests   = 50
		prompt     = 10
		output     = 490 // 500 tokens per request with the prompt
	)
	addr := testutil.StartRedis(t)

	// The provider answers nobody until all 50 requests are either inside the provider
	// or already refused, so every request that gets in is in flight at the same time.
	var arrived sync.WaitGroup
	arrived.Add(requests)
	prov := &scriptedProvider{promptTokens: prompt, pieces: output, entered: arrived.Done, hold: make(chan struct{})}
	go func() { arrived.Wait(); close(prov.hold) }()

	replicas := []domain.GatewayService{
		newReplica(t, addr, teamBudget, prov),
		newReplica(t, addr, teamBudget, prov),
	}

	began := time.Now()
	var served, refused atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := replicas[i%len(replicas)].ChatCompletion(context.Background(), "team-a",
				hello(output), func(domain.Delta) error { return nil })
			switch {
			case err == nil:
				served.Add(1)
			case errors.Is(err, domain.ErrBudgetExceeded):
				refused.Add(1)
				arrived.Done()
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()

	refill := int64(time.Since(began).Seconds()*teamBudget/slowWindow) + 1
	t.Logf("served=%d refused=%d spent=%d budget=%d", served.Load(), refused.Load(), prov.spent.Load(), teamBudget)
	if spent := prov.spent.Load(); spent > teamBudget+refill {
		t.Errorf("spent %d tokens, want at most budget %d + refill %d", spent, teamBudget, refill)
	}
	if served.Load() == 0 {
		t.Error("nobody was served although the budget was full")
	}
}

// An answer that is cut short still costs the prompt plus what was delivered, both in
// the budget and in the usage numbers.
func TestAnswerCutShortIsCharged(t *testing.T) {
	t.Parallel()
	addr := testutil.StartRedis(t)
	const pieces, delivered = 400, 399

	cases := []struct {
		name string
		prov *scriptedProvider
		sink func(cancel context.CancelFunc) domain.Sink
	}{
		{
			name: "client goes away",
			prov: &scriptedProvider{promptTokens: 1, pieces: pieces},
			sink: func(cancel context.CancelFunc) domain.Sink {
				n := 0
				return func(domain.Delta) error {
					if n == delivered {
						cancel() // gRPC cancels the stream's context when the client leaves
						return errors.New("client gone")
					}
					n++
					return nil
				}
			},
		},
		{
			name: "provider dies",
			prov: &scriptedProvider{promptTokens: 1, pieces: pieces, dieAfter: delivered},
			sink: func(context.CancelFunc) domain.Sink {
				return func(domain.Delta) error { return nil }
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := newReplica(t, addr, 10_000, tc.prov)
			team := strings.ReplaceAll(tc.name, " ", "-")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if _, err := svc.ChatCompletion(ctx, team, hello(pieces), tc.sink(cancel)); err == nil {
				t.Fatal("expected an error for an answer cut short")
			}

			sum, err := svc.Usage(context.Background(), team)
			if err != nil {
				t.Fatalf("usage: %v", err)
			}
			charged := sum.BudgetTokens - sum.RemainingTokens
			t.Logf("delivered=%d charged=%d recorded=%d", delivered, charged, sum.TotalTokens)
			const want = delivered + 1 // the prompt "hello" is one token in the estimate
			if charged != want {
				t.Errorf("budget charged %d tokens, want %d", charged, want)
			}
			if sum.TotalTokens != want {
				t.Errorf("usage recorded %d tokens, want %d", sum.TotalTokens, want)
			}
		})
	}
}
