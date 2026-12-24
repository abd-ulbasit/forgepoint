package domain

import (
	"context"
	"errors"
	"testing"
	"time"
)

// silentProvider never sends a piece. The client gives up while waiting for it, which
// ends the attempt the way each kind of backend does: with an error from Chat (no
// response yet) or with a closed channel (response started, no token yet).
type silentProvider struct {
	fakeProvider
	leave     context.CancelFunc
	failStart bool
}

func (p *silentProvider) Chat(ctx context.Context, _ ChatRequest) (<-chan Delta, error) {
	p.leave()
	<-ctx.Done()
	if p.failStart {
		return nil, ctx.Err()
	}
	out := make(chan Delta)
	close(out)
	return out, nil
}

// A client that leaves before the first token was served nothing, so it pays nothing and
// billing hears nothing. In particular no fallback provider may be started for it: one
// that has its answer ready would race its first piece against the dead context, and the
// team would be charged whenever the piece won. Hence the repetition.
func TestChatCompletion_ClientGoneBeforeTheFirstToken(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		before        bool // the client is gone before any provider is tried
		failStart     bool
		wantFirstCall int
	}{
		{name: "provider had not answered yet", failStart: true, wantFirstCall: 1},
		{name: "provider had sent no token yet", wantFirstCall: 1},
		{name: "before any provider was called", before: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var charged, events, fallbackCalls int
			const runs = 200
			for range runs {
				ctx, cancel := context.WithCancel(context.Background())
				first := &silentProvider{leave: cancel, failStart: tc.failStart}
				first.kind = ProviderKindOllama
				fallback := &fakeProvider{kind: ProviderKindStub, words: words(5), promptTok: 40, outputTok: 5}
				providers := []Provider{first, fallback}
				if tc.before {
					cancel()
					providers = []Provider{fallback}
				}
				bud, book := &fakeBudget{budget: 1000}, &ledger{}
				svc := NewGatewayService(ServiceDeps{
					Providers: NewProviderRegistry(providers...),
					Breakers:  NewBreakerRegistry(BreakerTuning{}, time.Now),
					Budget:    bud,
					Usage:     book,
					Publisher: book,
				})
				_, err := svc.ChatCompletion(ctx, "team-a", userReq("hello"), func(Delta) error { return ctx.Err() })
				cancel()
				if !errors.Is(err, ErrAllProvidersFailed) && !errors.Is(err, errSinkFailed) {
					t.Fatalf("err = %v, want a failed completion", err)
				}
				if len(bud.settled) != 1 {
					t.Fatalf("settled %v, want exactly one settlement", bud.settled)
				}
				if bud.settled[0] != 0 {
					charged++
				}
				events += len(book.events) + len(book.prompt)
				fallbackCalls += fallback.calls
			}
			if charged != 0 || events != 0 || fallbackCalls != 0 {
				t.Errorf("of %d runs %d were charged, with %d usage records and events, and the fallback was called %d times; want 0 of each",
					runs, charged, events, fallbackCalls)
			}
		})
	}
}
