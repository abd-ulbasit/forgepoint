package events

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/abd-ulbasit/forgepoint/services/ai-gateway/internal/domain"
)

// recorder keeps the JSON a consumer would receive.
type recorder struct{ subject, body string }

func (r *recorder) Publish(_ context.Context, subject string, payload any) error {
	b, err := json.Marshal(payload)
	r.subject, r.body = subject, string(b)
	return err
}

func TestCompletionServed_PartialIsAnAdditiveField(t *testing.T) {
	t.Parallel()
	ev := domain.CompletionServed{RequestID: "r1", Team: "team-a", PromptTokens: 1, OutputTokens: 399, TotalTokens: 400}
	for _, partial := range []bool{false, true} {
		ev.Partial = partial
		rec := &recorder{}
		if err := NewPublisher(rec).PublishCompletionServed(context.Background(), ev); err != nil {
			t.Fatal(err)
		}
		if rec.subject != SubjectCompletionServed || !strings.Contains(rec.body, `"totalTokens":400`) {
			t.Errorf("published %s on %s", rec.body, rec.subject)
		}
		// The event of a full answer must not change at all.
		if got := strings.Contains(rec.body, `"partial"`); got != partial {
			t.Errorf("partial=%v: body %s", partial, rec.body)
		}
	}
}
