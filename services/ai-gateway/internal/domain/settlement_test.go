// settlement_test.go: every way out of ChatCompletion pays for the request exactly once.
package domain

import (
	"context"
	"errors"
	"testing"
	"time"
)

// ledger is a UsageStore and an EventPublisher that records what it was given and
// whether the context it was given was still alive.
type ledger struct {
	prompt, output []int32
	events         []CompletionServed
	ctxErrs        []error
	noDeadline     bool
}

func (l *ledger) saw(ctx context.Context) {
	l.ctxErrs = append(l.ctxErrs, ctx.Err())
	if _, ok := ctx.Deadline(); !ok {
		l.noDeadline = true
	}
}

func (l *ledger) Add(ctx context.Context, _ string, prompt, output int32) error {
	l.saw(ctx)
	l.prompt, l.output = append(l.prompt, prompt), append(l.output, output)
	return nil
}
func (l *ledger) Get(context.Context, string) (int64, int64, int64, error) { return 0, 0, 0, nil }
func (l *ledger) PublishCompletionServed(ctx context.Context, ev CompletionServed) error {
	l.saw(ctx)
	l.events = append(l.events, ev)
	return nil
}
func (l *ledger) PublishWarmSignal(context.Context, WarmSignal) error { return nil }

// panicProvider panics inside Chat.
type panicProvider struct{ fakeProvider }

func (p *panicProvider) Chat(context.Context, ChatRequest) (<-chan Delta, error) {
	panic("provider bug")
}

// countingProvider puts its prompt count on the first piece and then closes its channel
// early, as the Anthropic adapter does on a malformed event. (When the connection drops,
// that adapter sends a normal final frame instead, so the answer counts as complete.)
type countingProvider struct{ fakeProvider }

func (p *countingProvider) Chat(context.Context, ChatRequest) (<-chan Delta, error) {
	out := make(chan Delta, 2)
	out <- Delta{Text: "one ", Usage: TokenUsage{PromptTokens: 31}}
	out <- Delta{Text: "two "}
	close(out)
	return out, nil
}

func words(n int) []string {
	w := make([]string, n)
	for i := range w {
		w[i] = "tok "
	}
	return w
}

func TestChatCompletion_EveryPathSettlesExactlyOnce(t *testing.T) {
	t.Parallel()
	// The prompt "hello" is one token in the estimate.
	full := func() *fakeProvider {
		return &fakeProvider{kind: ProviderKindStub, words: words(5), promptTok: 40, outputTok: 5}
	}
	down := func() *fakeProvider {
		return &fakeProvider{kind: ProviderKindOllama, startErr: errors.New("connection refused")}
	}
	// leaveAt returns a sink that accepts n pieces; then the client leaves, which also
	// cancels the context, as gRPC does.
	leaveAt := func(n int) func(context.CancelFunc) Sink {
		return func(cancel context.CancelFunc) Sink {
			return func(Delta) error {
				if n == 0 {
					cancel()
					return errors.New("client gone")
				}
				n--
				return nil
			}
		}
	}

	cases := []struct {
		name       string
		providers  []Provider
		sink       func(context.CancelFunc) Sink // nil: accept everything
		cached     bool
		pin        ProviderKind
		reserveErr error

		wantErr      error // nil: none
		wantPanic    bool
		wantSettled  int64
		wantUsage    bool // prompt/output below are recorded and published
		prompt, out  int32
		wantPartial  bool
		wantServedBy ProviderKind
		wantHitEvent bool
	}{
		{name: "success", providers: []Provider{full()},
			wantSettled: 45, wantUsage: true, prompt: 40, out: 5, wantServedBy: ProviderKindStub},
		{name: "client leaves with the last piece accepted", providers: []Provider{full()},
			sink: func(cancel context.CancelFunc) Sink {
				n := 0
				return func(Delta) error {
					if n++; n == 5 {
						cancel()
					}
					return nil
				}
			},
			wantSettled: 45, wantUsage: true, prompt: 40, out: 5, wantServedBy: ProviderKindStub},
		{name: "start failure then failover charges only the one that served", providers: []Provider{down(), full()},
			wantSettled: 45, wantUsage: true, prompt: 40, out: 5, wantServedBy: ProviderKindStub},
		{name: "error frame before any piece, then failover",
			providers:   []Provider{&fakeProvider{kind: ProviderKindOllama, inbandFail: true}, full()},
			wantSettled: 45, wantUsage: true, prompt: 40, out: 5, wantServedBy: ProviderKindStub},
		{name: "every provider fails to start", providers: []Provider{down()},
			wantErr: ErrAllProvidersFailed, wantSettled: 0},
		{name: "no provider", providers: []Provider{full()}, pin: ProviderKindOpenAI,
			wantErr: ErrNoProvider, wantSettled: 0},
		{name: "client gone after 3 pieces",
			providers: []Provider{&fakeProvider{kind: ProviderKindOllama, words: words(9)}}, sink: leaveAt(3),
			wantErr: errSinkFailed, wantSettled: 4, wantUsage: true, prompt: 1, out: 3, wantPartial: true, wantServedBy: ProviderKindOllama},
		{name: "client gone at the first piece still pays the prompt",
			providers: []Provider{&fakeProvider{kind: ProviderKindOllama, words: words(9)}}, sink: leaveAt(0),
			wantErr: errSinkFailed, wantSettled: 1, wantUsage: true, prompt: 1, wantPartial: true, wantServedBy: ProviderKindOllama},
		{name: "provider closes the stream early",
			providers: []Provider{&fakeProvider{kind: ProviderKindOllama, words: words(3), earlyClose: true}, full()},
			wantErr:   ErrAllProvidersFailed, wantSettled: 4, wantUsage: true, prompt: 1, out: 3, wantPartial: true, wantServedBy: ProviderKindOllama},
		{name: "provider sends an error frame after 3 pieces",
			providers: []Provider{&fakeProvider{kind: ProviderKindOllama, words: words(3), inbandFail: true}, full()},
			wantErr:   ErrAllProvidersFailed, wantSettled: 4, wantUsage: true, prompt: 1, out: 3, wantPartial: true, wantServedBy: ProviderKindOllama},
		{name: "cut short with the provider's own prompt count",
			providers: []Provider{&countingProvider{fakeProvider{kind: ProviderKindAnthropic}}},
			wantErr:   ErrAllProvidersFailed, wantSettled: 33, wantUsage: true, prompt: 31, out: 2, wantPartial: true, wantServedBy: ProviderKindAnthropic},
		{name: "full answer without any count is estimated",
			providers:   []Provider{&fakeProvider{kind: ProviderKindStub, words: words(5)}},
			wantSettled: 6, wantUsage: true, prompt: 1, out: 5, wantServedBy: ProviderKindStub},
		{name: "cache hit", providers: []Provider{full()}, cached: true,
			wantSettled: 0, wantHitEvent: true, wantServedBy: ProviderKindOllama},
		{name: "cache hit, client gone", providers: []Provider{full()}, cached: true, sink: leaveAt(0),
			wantErr: errSinkFailed, wantSettled: 0},
		{name: "panic before any piece", providers: []Provider{&panicProvider{}},
			wantPanic: true, wantSettled: 0},
		{name: "panic after 2 pieces", providers: []Provider{full()},
			sink: func(context.CancelFunc) Sink {
				n := 0
				return func(Delta) error {
					if n++; n == 3 {
						panic("sink bug")
					}
					return nil
				}
			},
			wantPanic: true, wantSettled: 3, wantUsage: true, prompt: 1, out: 2, wantPartial: true, wantServedBy: ProviderKindStub},
		{name: "store down at the start still charges after", providers: []Provider{full()}, reserveErr: errors.New("redis down"),
			wantSettled: 45, wantUsage: true, prompt: 40, out: 5, wantServedBy: ProviderKindStub},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			bud := &fakeBudget{budget: 1000, reserveErr: tc.reserveErr}
			book := &ledger{}
			deps := ServiceDeps{
				Providers:       NewProviderRegistry(tc.providers...),
				Breakers:        NewBreakerRegistry(BreakerTuning{}, time.Now),
				Budget:          bud,
				Usage:           book,
				Publisher:       book,
				EvalIncludeText: true,
			}
			if tc.cached {
				vec := []float32{1, 0, 0}
				cache := newFakeCache()
				cache.byTeam["team-a"] = []CachedCompletion{{
					Embedding: vec, Response: "stored", ServedBy: ProviderKindOllama,
					Usage: TokenUsage{PromptTokens: 5, CompletionTokens: 1},
				}}
				deps.Cache, deps.Embedder = cache, &fakeEmbedder{vectors: map[string][]float32{"user: hello": vec}}
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sink := func(Delta) error { return nil }
			if tc.sink != nil {
				sink = tc.sink(cancel)
			}
			req := userReq("hello")
			req.RequestID, req.Provider = "req-1", tc.pin

			var err error
			panicked := func() (p bool) {
				defer func() { p = recover() != nil }()
				_, err = NewGatewayService(deps).ChatCompletion(ctx, "team-a", req, sink)
				return false
			}()

			if panicked != tc.wantPanic {
				t.Fatalf("panicked = %v, want %v", panicked, tc.wantPanic)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if len(bud.settled) != 1 || bud.settled[0] != tc.wantSettled {
				t.Errorf("settled %v, want exactly [%d]", bud.settled, tc.wantSettled)
			}
			for _, e := range append(bud.settleCtx, book.ctxErrs...) {
				if e != nil {
					t.Errorf("a settlement step ran on a dead context: %v", e)
				}
			}
			if book.noDeadline {
				t.Error("a settlement step ran without a timeout")
			}

			if !tc.wantUsage {
				if len(book.prompt) != 0 {
					t.Errorf("usage recorded %v/%v, want nothing", book.prompt, book.output)
				}
			} else if len(book.prompt) != 1 || book.prompt[0] != tc.prompt || book.output[0] != tc.out {
				t.Errorf("usage recorded %v/%v, want exactly [%d]/[%d]", book.prompt, book.output, tc.prompt, tc.out)
			}

			if !tc.wantUsage && !tc.wantHitEvent {
				if len(book.events) != 0 {
					t.Fatalf("events = %+v, want none", book.events)
				}
				return
			}
			if len(book.events) != 1 {
				t.Fatalf("%d events, want exactly one", len(book.events))
			}
			ev := book.events[0]
			if ev.RequestID != "req-1" || ev.Team != "team-a" || ev.Provider != tc.wantServedBy ||
				ev.Partial != tc.wantPartial || ev.CacheHit != tc.wantHitEvent {
				t.Errorf("event = %+v", ev)
			}
			if tc.wantUsage && (ev.PromptTokens != tc.prompt || ev.OutputTokens != tc.out || ev.TotalTokens != tc.prompt+tc.out) {
				t.Errorf("event tokens = %d+%d=%d, want %d+%d", ev.PromptTokens, ev.OutputTokens, ev.TotalTokens, tc.prompt, tc.out)
			}
			if tc.wantPartial && (ev.PromptText != "" || ev.ResponseText != "") {
				t.Error("a partial answer must not carry its text: the quality judge would score it as a whole one")
			}
		})
	}
}

// limitProvider records the output limit it was given and uses all of it.
type limitProvider struct{ got int32 }

func (p *limitProvider) Kind() ProviderKind { return ProviderKindStub }
func (p *limitProvider) Models() []string   { return nil }
func (p *limitProvider) Chat(_ context.Context, req ChatRequest) (<-chan Delta, error) {
	p.got = req.MaxTokens
	out := make(chan Delta, 2)
	out <- Delta{Text: "cut"}
	out <- Delta{Done: true, FinishReason: FinishReasonLength, Usage: TokenUsage{PromptTokens: 1, CompletionTokens: req.MaxTokens}}
	close(out)
	return out, nil
}

func TestChatCompletion_ProviderGetsTheReservedLimit(t *testing.T) {
	t.Parallel()
	hold := promptHold(userReq("hello").Messages)
	cases := []struct {
		name         string
		asked        int32
		configured   int32
		grant        int64 // what the budget still has for the answer; 0 = plenty
		wantReserved int64
		wantLimit    int32
	}{
		{name: "none set, built-in default", wantReserved: hold + 1024, wantLimit: 1024},
		{name: "none set, configured default", configured: 200, wantReserved: hold + 200, wantLimit: 200},
		{name: "negative means none", asked: -1, wantReserved: hold + 1024, wantLimit: 1024},
		{name: "the request's own limit", asked: 5000, configured: 200, wantReserved: hold + 5000, wantLimit: 5000},
		{name: "lowered to what is left", asked: 5000, grant: 70, wantReserved: hold + 5000, wantLimit: 70},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			prov, bud := &limitProvider{}, &fakeBudget{grant: tc.grant}
			svc := NewGatewayService(ServiceDeps{
				Providers:        NewProviderRegistry(prov),
				Breakers:         NewBreakerRegistry(BreakerTuning{}, time.Now),
				Budget:           bud,
				DefaultMaxTokens: tc.configured,
			})
			req := userReq("hello")
			req.MaxTokens = tc.asked
			if _, err := svc.ChatCompletion(context.Background(), "team-a", req, func(Delta) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if prov.got != tc.wantLimit {
				t.Errorf("provider was given a limit of %d, want %d", prov.got, tc.wantLimit)
			}
			if len(bud.reserved) != 1 || bud.reserved[0] != tc.wantReserved {
				t.Errorf("reserved %v, want [%d]", bud.reserved, tc.wantReserved)
			}
		})
	}
}

// An answer cut off at a limit the gateway chose must not be replayed to others as if it
// were complete. A limit the caller chose keeps working as before.
func TestChatCompletion_AnswerCutByTheGatewayIsNotCached(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		asked int32
		grant int64
		want  int
	}{
		{name: "default limit", want: 0},
		{name: "lowered by the budget", asked: 500, grant: 20, want: 0},
		{name: "the caller's own limit", asked: 500, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cache := newFakeCache()
			svc := newCachedService(t, &fakeEmbedder{}, cache, &fakeBudget{grant: tc.grant}, nil, &limitProvider{})
			req := userReq("hello")
			req.MaxTokens = tc.asked
			if _, err := svc.ChatCompletion(context.Background(), "team-a", req, func(Delta) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if cache.storeCalls != tc.want {
				t.Errorf("stored %d times, want %d", cache.storeCalls, tc.want)
			}
		})
	}
}

func TestTokenEstimates(t *testing.T) {
	t.Parallel()
	texts := []string{"", "a", "hello world", "a b c d e f", "https://example.com/a/very/long/path?with=query",
		"  spaces   around  ", "日本語のテキスト", "line\nbreak\ttab"}
	for _, text := range texts {
		// Counting piece by piece must give the same number as counting the whole text.
		var c tokenCounter
		for _, r := range text {
			c.add(string(r))
		}
		if got, want := c.tokens(), EstimateTokens(text); got != want {
			t.Errorf("%q: %d in pieces, %d whole", text, got, want)
		}
		// The hold must cover the estimate, or an estimated charge could exceed it.
		msgs := []Message{{Content: text}}
		if hold, est := promptHold(msgs), int64(EstimatePromptTokens(msgs)); hold < est {
			t.Errorf("%q: hold %d is below the estimate %d", text, hold, est)
		}
	}
	if got := EstimateTokens("a b c d e f"); got != 6 {
		t.Errorf("six words = %d tokens, want 6", got)
	}
}

// The estimate of what was delivered never goes above the limit the provider was given,
// so an estimate alone cannot charge more output than was reserved.
func TestChatCompletion_EstimatedOutputStaysWithinTheLimit(t *testing.T) {
	t.Parallel()
	bud := &fakeBudget{}
	svc := newService(t, bud, BreakerTuning{}, &fakeProvider{kind: ProviderKindStub, words: words(9)})
	req := userReq("hello")
	req.MaxTokens = 4
	if _, err := svc.ChatCompletion(context.Background(), "team-a", req, func(Delta) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if len(bud.settled) != 1 || bud.settled[0] != 5 {
		t.Errorf("settled %v, want exactly [5]: 1 prompt token and the limit of 4", bud.settled)
	}
}
