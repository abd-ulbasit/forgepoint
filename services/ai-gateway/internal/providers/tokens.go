// tokens.go: token-count ESTIMATES for the provider adapters.
//
// ============================================================================
// WHY ESTIMATE TOKENS HERE (and where the real counts come from)
// ============================================================================
//
// The AUTHORITATIVE token counts for a real backend come FROM the backend: Ollama
// returns prompt_eval_count (prompt tokens) and eval_count (output tokens) on its
// `done:true` line; OpenAI returns a usage block. The gateway uses those verbatim
// (see ollama.go). This estimator is only for:
//
//   - the StubProvider, which has no real tokenizer (it fabricates a deterministic
//     count so tests can assert exact usage/cost), and
//   - a FALLBACK when a real backend omits a count (defensive; a missing count
//     should never zero out cost metering).
//
// THE HEURISTIC: ~1 token per whitespace-separated word, with a char-based floor so
// a long single "word" (a URL, a code blob) isn't undercounted. This is the common
// "tokens ≈ 0.75 * words ≈ chars/4" rule of thumb. It is NOT a real BPE tokenizer
// (that would need the model's vocab) — and it doesn't need to be: for the stub it
// only needs to be DETERMINISTIC and roughly proportional, and for the fallback it
// only needs to be non-zero and sane. Real metering uses the backend's exact count.
package providers

import (
	"github.com/abd-ulbasit/forgepoint/services/ai-gateway/internal/domain"
)

// promptTokenCount sums the estimated tokens across all input message contents. This
// is the stub's prompt-token figure and the fallback when a real backend omits its
// prompt_eval_count. The estimator itself lives in the domain because the use case also
// needs it, to charge for an answer that was cut short.
func promptTokenCount(messages []domain.Message) int32 {
	return domain.EstimatePromptTokens(messages)
}
