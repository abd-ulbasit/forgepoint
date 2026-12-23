// redis_budget.go — the per-team TOKEN BUDGET store over Redis. Implements
// domain.BudgetStore.
//
// ============================================================================
// TOKEN BUDGET vs. REQUEST RATE LIMIT (why this is its own adapter)
// ============================================================================
//
// The inference gateway rate-limits REQUESTS per api-key (a fast throughput shaper).
// The AI gateway budgets TOKENS per TEAM over a rolling window (a cost cap). The
// unit of spend is the LLM token, whose exact number is unknown until a completion
// finishes but whose maximum is known before it starts. So the budget is spent in two
// steps: Reserve holds the maximum before the provider is called, Settle gives back what
// was not used. See the domain.BudgetStore port doc for the rules and the bounds.
//
// This is the SAME Redis token-bucket family the inference gateway uses (atomic Lua,
// lazy refill, server-clock, self-evicting TTL), re-denominated from "request
// tokens" to "LLM tokens" and re-keyed from api-key to team. Reusing the proven
// shape (not reinventing) is the explicit instruction and the right call: the
// concurrency hazard (two replicas double-spending the last of a team's budget) and
// its fix (one atomic Lua read-modify-write on the Redis server clock) are identical.
//
// ============================================================================
// STATE LAYOUT
// ============================================================================
//
//	KEY                       TYPE  FIELDS              PURPOSE
//	─────────────────────────────────────────────────────────────────────────
//	fp:ai:budget:<team>       HASH  tokens (float)      remaining tokens in window
//	                                ts     (float, ms)   last refill timestamp
//	fp:ai:budget-hold:<id>    STR   tokens (int)        what one request has reserved,
//	                                or "settled"         see WHEN THE ANSWER IS LOST
//
// One hash per team. `tokens` is what is left after spending AND after the holds of
// requests in flight; it refills toward `budget` at budget/windowSeconds tokens/sec (a
// rolling refill that approximates a per-window cap without a hard window reset, so a
// team isn't fully blocked the instant before a window boundary then flooded the instant
// after: the fixed-window 2x-burst problem).
//
// WHY EACH HOLD HAS ITS OWN KEY: Settle must work exactly once. go-redis repeats a
// command whose reply timed out, although the script may have run, and giving the same
// tokens back twice would create budget out of nothing. Settle deletes the hold key in
// the same script that returns the tokens, so a repeated call finds no hold and changes
// nothing. A repeated Reserve finds its own hold and returns the same answer.
//
// WHEN THE ANSWER IS LOST: if every try of a Reserve times out, the gateway does not know
// whether it holds anything. It keeps the id and marks the reservation unconfirmed. Settle
// then closes the hold if there is one and charges the use in full if there is none. It
// leaves "settled" in the hold key instead of deleting it. That keeps a repeated Settle
// from charging twice, and a Reserve that reaches Redis late from holding tokens for a
// request that is already over.
//
// A CRASHED GATEWAY leaves its hold key and the lowered balance behind. No cleanup job
// is needed: the hash refills to `budget` within one window whatever happened to it, and
// the hold key expires. Reclaiming the hold as well would return the tokens twice.
//
// The scripts touch two keys that do not share a hash slot. That is fine for the single
// Redis this service connects to; Redis Cluster would need a hash tag in both keys.
package budget

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/abd-ulbasit/forgepoint/services/ai-gateway/internal/domain"
)

// refillLua opens every script: it loads the team's bucket, refills it on the Redis
// server clock, and leaves the balance in `tokens`. save() writes it back.
//
//	KEYS[1]        the budget hash key (fp:ai:budget:<team>)
//	ARGV[1] rate   tokens refilled per second (budget / windowSeconds)
//	ARGV[2] budget bucket capacity (the team's window token budget)
//	ARGV[3] ttl_ms key TTL to evict idle teams (longer than a full refill)
const refillLua = `
local rate    = tonumber(ARGV[1])
local budget  = tonumber(ARGV[2])
local ttl_ms  = tonumber(ARGV[3])

local data    = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local t       = redis.call('TIME')
local now_ms  = (tonumber(t[1]) * 1000) + (tonumber(t[2]) / 1000)
local tokens  = tonumber(data[1])
local ts      = tonumber(data[2])
if tokens == nil then
  tokens = budget   -- first sighting: full budget for the window.
  ts     = now_ms
end
local elapsed = now_ms - ts
if elapsed < 0 then elapsed = 0 end
tokens = math.min(budget, tokens + (rate * (elapsed / 1000.0)))

local function save()
  redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now_ms)
  redis.call('PEXPIRE', KEYS[1], ttl_ms)
end
`

// peekScript only refills and reads. Returns the balance, rounded down.
const peekScript = refillLua + `
save()
return math.floor(tokens)
`

// reserveScript holds prompt + output tokens, with the output lowered to what is left.
//
//	KEYS[2]            the hold key of this request
//	ARGV[4] prompt     tokens the prompt may take
//	ARGV[5] max_output most tokens the answer may take
//
// Returns the granted output, or 0 when not even one output token fits (nothing held).
const reserveScript = refillLua + `
local prompt = tonumber(ARGV[4])
local hold   = redis.call('GET', KEYS[2])
if hold == 'settled' then return 0 end           -- too late: the request is over.
if hold then return tonumber(hold) - prompt end   -- a repeat of a call that already worked.

local output = math.min(tonumber(ARGV[5]), math.floor(tokens) - prompt)
if output < 1 then
  save()
  return 0
end
tokens = tokens - (prompt + output)
save()
redis.call('SET', KEYS[2], prompt + output, 'PX', ttl_ms)
return output
`

// settleScript replaces a hold by the tokens really used.
//
//	KEYS[2]             the hold key
//	ARGV[4] used        tokens really used (0 = release)
//	ARGV[5] unconfirmed 1 when the gateway does not know whether the hold exists
//
// Returns 1, or 0 when there is nothing to settle: it was settled before, or a confirmed
// hold has expired, which means that the refill has already returned it.
// The balance may go below zero when more was used than held; it refills from there.
const settleScript = refillLua + `
local unconfirmed = ARGV[5] == '1'
local hold = redis.call('GET', KEYS[2])
if hold == 'settled' or not (hold or unconfirmed) then return 0 end
if unconfirmed then
  redis.call('SET', KEYS[2], 'settled', 'PX', ttl_ms)
else
  redis.call('DEL', KEYS[2])
end
tokens = math.min(budget, tokens + tonumber(hold or 0) - tonumber(ARGV[4]))
save()
return 1
`

var (
	peek    = goredis.NewScript(peekScript)
	reserve = goredis.NewScript(reserveScript)
	settle  = goredis.NewScript(settleScript)
)

// RedisBudget is the Redis token-budget implementation of domain.BudgetStore.
type RedisBudget struct {
	rdb *goredis.Client

	budget     int64   // per-team window token budget (capacity).
	ratePerSec float64 // refill rate = budget / windowSeconds.
	ttl        time.Duration
}

const (
	teamPrefix = "fp:ai:budget:"
	holdPrefix = "fp:ai:budget-hold:"
)

// Config tunes the budget. WindowSeconds is the rolling window over which a team may
// spend Budget tokens; the refill rate is derived so the bucket fully refills in one
// window. Defaults make it runnable locally.
type Config struct {
	// Budget is the per-team token allowance per window. 0 → unlimited (the store
	// then always allows and never blocks; Usage reports budget=0).
	Budget int64
	// WindowSeconds is the rolling window length. Default 3600 (1 hour).
	WindowSeconds int64
}

// NewRedisBudget builds the adapter. A zero Budget means UNLIMITED: Reserve always
// allows, Settle does nothing, and Usage reports budget 0 (the proto's "0 = unlimited"
// convention).
func NewRedisBudget(rdb *goredis.Client, cfg Config) *RedisBudget {
	if cfg.WindowSeconds <= 0 {
		cfg.WindowSeconds = 3600
	}
	var rate float64
	if cfg.Budget > 0 {
		rate = float64(cfg.Budget) / float64(cfg.WindowSeconds)
	}
	// TTL = one window + a margin so an active team's key never expires mid-window and
	// an idle team's key self-evicts shortly after a full window of inactivity.
	ttl := time.Duration(cfg.WindowSeconds)*time.Second + time.Minute
	return &RedisBudget{
		rdb:        rdb,
		budget:     cfg.Budget,
		ratePerSec: rate,
		ttl:        ttl,
	}
}

// Compile-time proof we satisfy the port.
var _ domain.BudgetStore = (*RedisBudget)(nil)

// Reserve holds prompt + maxOutput tokens, or less output when less is left. An
// UNLIMITED budget holds nothing and grants the full maxOutput. An error comes with an
// unconfirmed reservation, because the script may have run.
func (b *RedisBudget) Reserve(ctx context.Context, team string, prompt, maxOutput int64) (domain.Reservation, bool, error) {
	r := domain.Reservation{Team: team, MaxOutput: maxOutput}
	if b.budget <= 0 {
		return r, true, nil
	}
	r.ID = rand.Text()
	granted, err := b.run(ctx, reserve, []string{teamPrefix + team, holdPrefix + r.ID}, prompt, maxOutput)
	if err != nil {
		r.Unconfirmed = true
		return r, false, err
	}
	if granted < 1 {
		return domain.Reservation{}, false, nil
	}
	r.MaxOutput = granted
	return r, true, nil
}

// Settle replaces the hold by the tokens really used.
func (b *RedisBudget) Settle(ctx context.Context, r domain.Reservation, used int64) error {
	if b.budget <= 0 || r.ID == "" {
		return nil
	}
	unconfirmed := 0
	if r.Unconfirmed {
		unconfirmed = 1
	}
	_, err := b.run(ctx, settle, []string{teamPrefix + r.Team, holdPrefix + r.ID}, max(used, 0), unconfirmed)
	return err
}

// Usage returns (consumed, budget). consumed = budget - remaining (clamped >= 0), so it
// includes what requests in flight have reserved. It refills and reads, nothing more.
func (b *RedisBudget) Usage(ctx context.Context, team string) (int64, int64, error) {
	if b.budget <= 0 {
		return 0, 0, nil // unlimited: 0 budget per the proto convention, 0 consumed reported.
	}
	remaining, err := b.run(ctx, peek, []string{teamPrefix + team})
	if err != nil {
		return 0, 0, err
	}
	return max(b.budget-remaining, 0), b.budget, nil
}

// run executes one of the scripts on the team's bucket (keys[0]). The team comes from
// the verified claims (never a request field), so there is no injection surface, but the
// fixed prefix still bounds the keyspace a principal can address.
func (b *RedisBudget) run(ctx context.Context, script *goredis.Script, keys []string, args ...any) (int64, error) {
	argv := append([]any{b.ratePerSec, b.budget, b.ttl.Milliseconds()}, args...)
	n, err := script.Run(ctx, b.rdb, keys, argv...).Int64()
	if err != nil {
		return 0, fmt.Errorf("budget: script on %q: %w", keys[0], err)
	}
	return n, nil
}
