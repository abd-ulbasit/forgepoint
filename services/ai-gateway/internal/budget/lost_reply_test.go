// lost_reply_test.go: Redis runs a script but its answer never arrives. The gateway then
// does not know whether it holds tokens.
package budget

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/abd-ulbasit/forgepoint/services/ai-gateway/internal/domain"
)

var errLost = errors.New("i/o timeout")

// replyLoser lets commands reach Redis and run, and then drops their replies while on.
type replyLoser struct{ on atomic.Bool }

func (l *replyLoser) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (l *replyLoser) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}
func (l *replyLoser) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && l.on.Load() { // an error (NOSCRIPT) means that nothing ran yet
			cmd.SetErr(errLost)
			return errLost
		}
		return err
	}
}

// flakyProvider answers with 100 output tokens after a 1 token prompt. Redis replies
// again by the time it is called.
type flakyProvider struct{ lose *replyLoser }

func (p flakyProvider) Kind() domain.ProviderKind { return domain.ProviderKindStub }
func (p flakyProvider) Models() []string          { return nil }
func (p flakyProvider) Chat(context.Context, domain.ChatRequest) (<-chan domain.Delta, error) {
	p.lose.on.Store(false)
	out := make(chan domain.Delta, 2)
	out <- domain.Delta{Text: "answer"}
	out <- domain.Delta{Done: true, FinishReason: domain.FinishReasonStop,
		Usage: domain.TokenUsage{PromptTokens: 1, CompletionTokens: 100}}
	close(out)
	return out, nil
}

// The request is served (fail open) and must cost what it used, not that plus a hold
// nobody remembers.
func TestLostReserveReply_ChargesOnlyTheUse(t *testing.T) {
	t.Parallel()
	b := stores(t, 1, Config{Budget: 10_000, WindowSeconds: slow})[0]
	lose := &replyLoser{}
	b.rdb.AddHook(lose)
	balance(t, b) // opens the connection: its handshake must not lose replies
	svc := domain.NewGatewayService(domain.ServiceDeps{
		Providers: domain.NewProviderRegistry(flakyProvider{lose}),
		Breakers:  domain.NewBreakerRegistry(domain.BreakerTuning{}, time.Now),
		Budget:    b,
	})

	lose.on.Store(true)
	_, err := svc.ChatCompletion(context.Background(), team, domain.ChatRequest{
		MaxTokens: 5000,
		Messages:  []domain.Message{{Role: domain.RoleUser, Content: "hello"}},
	}, func(domain.Delta) error { return nil })
	if err != nil {
		t.Fatalf("the gateway must serve when the budget store does not answer: %v", err)
	}
	if left := balance(t, b); left != 10_000-101 {
		t.Errorf("charged %d tokens for an answer that used 101", 10_000-left)
	}
}

// Whatever became of a Reserve without an answer, the request pays its use exactly once.
func TestUnconfirmedReservation(t *testing.T) {
	t.Parallel()
	b := stores(t, 1, Config{Budget: 1000, WindowSeconds: slow})[0]
	lose := &replyLoser{}
	b.rdb.AddHook(lose)
	balance(t, b)
	ctx := context.Background()

	lost := func(prompt, output int64) domain.Reservation {
		t.Helper()
		lose.on.Store(true)
		defer lose.on.Store(false)
		r, ok, err := b.Reserve(ctx, team, prompt, output)
		if !errors.Is(err, errLost) || ok || r.ID == "" || !r.Unconfirmed {
			t.Fatalf("Reserve = %+v, %v, %v, want an unconfirmed reservation with the error", r, ok, err)
		}
		return r
	}

	r := lost(10, 490)
	if left := balance(t, b); left != 500 {
		t.Fatalf("balance = %d, want 500: the test needs a hold that was really taken", left)
	}
	mustSettle(t, b, r, 100)
	mustSettle(t, b, r, 100)
	if left := balance(t, b); left != 900 {
		t.Errorf("balance = %d, want 900: 100 used, settled twice", left)
	}

	mustSettle(t, b, lost(10, 490), 0)
	if left := balance(t, b); left != 900 {
		t.Errorf("balance = %d, want 900: nothing was served, so the hold goes back", left)
	}

	// The Reserve was stuck on the way and reaches Redis after the request is over.
	late := domain.Reservation{ID: "late", Team: team, Unconfirmed: true}
	mustSettle(t, b, late, 50)
	got, err := b.run(ctx, reserve, []string{teamPrefix + team, holdPrefix + late.ID}, 10, 300)
	if err != nil || got != 0 {
		t.Errorf("late reserve = %d, %v, want 0", got, err)
	}
	if left := balance(t, b); left != 850 {
		t.Errorf("balance = %d, want 850: a late reserve must hold nothing", left)
	}
	if ttl := b.rdb.PTTL(ctx, holdPrefix+late.ID).Val(); ttl <= 0 || ttl > b.ttl {
		t.Errorf("the settled mark has TTL %v, want one that ends by %v", ttl, b.ttl)
	}
}
