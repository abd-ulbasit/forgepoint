// tokens.go: the token-count ESTIMATES the gateway falls back on.
//
// The authoritative counts come from the provider, on the final frame of the stream.
// An answer that is cut short never gets that frame, so its cost has to be estimated
// from the text. The estimator lives in the domain (not in the provider adapters,
// which also use it) because the use case has to price such an answer, and the domain
// imports nothing but the standard library.
//
// It is a rule of thumb, not a tokenizer: roughly one token per word, or one per four
// characters, whichever is more. Real models usually produce somewhat more tokens than
// words, and hidden reasoning tokens never reach the gateway, so an estimate can be
// below what the provider bills.
package domain

import "unicode"

// tokenCounter estimates the tokens of a text that arrives in pieces, without keeping
// the text. Adding "ab" and then "cd" counts the same as adding "abcd".
type tokenCounter struct {
	runes, words int
	inWord       bool
}

func (c *tokenCounter) add(s string) {
	for _, r := range s {
		c.runes++
		space := unicode.IsSpace(r)
		if !space && !c.inWord {
			c.words++
		}
		c.inWord = !space
	}
}

func (c *tokenCounter) tokens() int32 {
	if c.runes == 0 {
		return 0
	}
	return int32(max(c.words, c.runes/4, 1)) //nolint:gosec // bounded by the message size
}

// EstimateTokens returns max(words, characters/4), and at least 1 for non-empty text.
func EstimateTokens(s string) int32 {
	var c tokenCounter
	c.add(s)
	return c.tokens()
}

// EstimatePromptTokens sums EstimateTokens over the message contents. It stands in for
// the provider's prompt count when the provider gave none.
func EstimatePromptTokens(messages []Message) int32 {
	var total int32
	for _, m := range messages {
		total += EstimateTokens(m.Content)
	}
	return total
}

// messageOverhead is what a chat template adds around each message (role markers).
const messageOverhead = 8

// promptHold is the UPPER estimate of the prompt that a reservation holds: one token per
// three bytes instead of per four characters, plus the template around each message.
// It is never below EstimatePromptTokens. It is still an estimate: dense text (symbols,
// digits) or a long system prompt built into the model can take more. See BudgetStore
// for what happens then.
func promptHold(messages []Message) int64 {
	var total int64
	for _, m := range messages {
		total += max(int64(EstimateTokens(m.Content)), int64(len(m.Content)+2)/3) + messageOverhead
	}
	return total
}
