// settlement.go: paying for a completion exactly once, on every way out of it.
//
// ChatCompletion reserves tokens before it calls a provider. From then on every exit
// must close the books: a full answer, an answer cut short because the client left or
// the provider died, a cache hit, no provider at all, or a panic in between. A `bill`
// carries what is needed for that. ChatCompletion defers bill.close(), so an exit
// nobody thought of still gives the tokens back or charges for what was delivered.
package domain

import (
	"context"
	"log/slog"
	"time"
)

// settlementTimeout bounds each of the three steps (budget, usage, event) on its own, so
// a hanging Redis cannot use up the time the billing event needs. The success path also
// waits for them before the final frame, so it is short.
const settlementTimeout = 3 * time.Second

// attempt is what one provider has done for the request so far.
type attempt struct {
	provider  ProviderKind
	started   bool         // the provider sent at least one piece, so it did real work
	reported  TokenUsage   // the provider's own counts, as far as it gave them
	delivered tokenCounter // the text the client's stream accepted
}

// see takes over the counts a provider put on a frame. A count of 0 means "not given".
func (a *attempt) see(u TokenUsage) {
	if u.PromptTokens > 0 {
		a.reported.PromptTokens = u.PromptTokens
	}
	if u.CompletionTokens > 0 {
		a.reported.CompletionTokens = u.CompletionTokens
	}
}

// bill is the open account of one ChatCompletion.
type bill struct {
	svc         *gatewayService
	team        string
	req         ChatRequest // MaxTokens is the limit the provider was given
	reservation Reservation
	start       time.Time
	attempt     attempt
	closed      bool
}

// usage returns the tokens of the current attempt: the provider's count where it gave
// one, an estimate where it did not. The estimated output is capped at the limit the
// provider had to respect.
func (b *bill) usage() TokenUsage {
	u := b.attempt.reported
	if u.PromptTokens == 0 {
		u.PromptTokens = EstimatePromptTokens(b.req.Messages)
	}
	if u.CompletionTokens == 0 {
		u.CompletionTokens = min(b.attempt.delivered.tokens(), b.req.MaxTokens)
	}
	u.TotalTokens = u.PromptTokens + u.CompletionTokens
	u.CostMicroUSD = costMicroUSD(b.attempt.provider, u.PromptTokens, u.CompletionTokens)
	return u
}

// event builds the served event for the current attempt.
func (b *bill) event(u TokenUsage, latency time.Duration) CompletionServed {
	return CompletionServed{
		RequestID:    b.req.RequestID,
		Team:         b.team,
		Model:        b.req.Model,
		Provider:     b.attempt.provider,
		PromptTokens: u.PromptTokens,
		OutputTokens: u.CompletionTokens,
		TotalTokens:  u.TotalTokens,
		CostMicroUSD: u.CostMicroUSD,
		LatencyMs:    latency.Milliseconds(),
	}
}

// charge closes the bill for tokens a provider really used: settle the reservation,
// record the usage split, publish the served event. Each step is best-effort (the
// client already has its answer) and only the first call does anything.
//
// ctx may already be cancelled, because a client that leaves cancels it. The work still
// has to be paid for, so every step runs on a detached context.
func (b *bill) charge(ctx context.Context, ev CompletionServed) {
	if b.closed {
		return
	}
	b.closed = true
	b.settle(ctx, int64(ev.TotalTokens))

	if b.team != "" && b.svc.usage != nil && ev.TotalTokens > 0 {
		stepCtx, cancel := detached(ctx)
		defer cancel()
		if err := b.svc.usage.Add(stepCtx, b.team, ev.PromptTokens, ev.OutputTokens); err != nil {
			slog.WarnContext(ctx, "ai-gateway: usage accumulator Add failed (breakdown may lag)",
				slog.String("team", b.team), slog.String("error", err.Error()))
		}
	}
	b.svc.publishServed(ctx, ev)
}

// close is deferred by ChatCompletion and does nothing after a charge. If a provider had
// started to answer, the answer was cut short: the team pays for the prompt plus what
// was delivered, and the event says it is partial. Otherwise nothing was served and the
// whole reservation goes back.
func (b *bill) close(ctx context.Context) {
	if b.closed {
		return
	}
	if !b.attempt.started {
		b.closed = true
		b.settle(ctx, 0)
		return
	}
	ev := b.event(b.usage(), b.svc.now().Sub(b.start))
	ev.Partial = true
	b.charge(ctx, ev)
}

// settle replaces the reservation by what was really used.
func (b *bill) settle(ctx context.Context, used int64) {
	if b.team == "" || b.svc.budget == nil {
		return
	}
	stepCtx, cancel := detached(ctx)
	defer cancel()
	if err := b.svc.budget.Settle(stepCtx, b.reservation, used); err != nil {
		slog.WarnContext(ctx, "ai-gateway: budget settle failed (the refill evens it out)",
			slog.String("team", b.team), slog.Int64("used", used), slog.String("error", err.Error()))
	}
}

// publishServed emits the served event, best-effort and off the client's context.
func (s *gatewayService) publishServed(ctx context.Context, ev CompletionServed) {
	if s.publisher == nil {
		return
	}
	stepCtx, cancel := detached(ctx)
	defer cancel()
	if err := s.publisher.PublishCompletionServed(stepCtx, ev); err != nil {
		slog.WarnContext(ctx, "ai-gateway: publishing the served event failed (billing will miss it)",
			slog.String("request_id", ev.RequestID), slog.String("error", err.Error()))
	}
}

// detached keeps ctx's values (trace, claims) but not its cancellation.
func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), settlementTimeout)
}
