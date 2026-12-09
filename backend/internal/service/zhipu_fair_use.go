package service

import (
	"context"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/tidwall/gjson"
)

const (
	ZhipuFairUseReason  GatewayFailureReason = "zhipu_fair_use"
	zhipuFairUseDefault                      = 5 * time.Minute
	zhipuFairUseMessage                      = "Zhipu fair-use rate limit (1313). Retry after the indicated interval."
)

// Passing zero reads the remaining hold. A positive duration can only extend it.
type zhipuFairUseStore interface {
	ZhipuFairUseCooldown(context.Context, int64, time.Duration) (time.Duration, error)
}

func isZhipuFairUseLimit(account *Account, status int, body []byte) bool {
	return account != nil && account.IsZhipu() && status == http.StatusTooManyRequests &&
		gjson.GetBytes(body, "error.code").String() == "1313"
}

func zhipuFairUseDelay(headers http.Header, now time.Time) time.Duration {
	if reset := parseRetryAfterResetTime(headers, now); reset != nil && reset.After(now) {
		return reset.Sub(now)
	}
	return zhipuFairUseDefault
}

// Keep a local deadline as soon as a rejection arrives, including when Redis is
// unavailable. Redis carries the hold across gateway restarts and instances.
func (s *RateLimitService) zhipuFairUseCooldown(ctx context.Context, id int64, minimum time.Duration) (time.Duration, error) {
	now := time.Now()
	s.zhipuFairUseMu.Lock()
	until := s.zhipuFairUseUntil[id]
	if minimum > 0 && now.Add(minimum).After(until) {
		if s.zhipuFairUseUntil == nil {
			s.zhipuFairUseUntil = make(map[int64]time.Time)
		}
		until = now.Add(minimum)
		s.zhipuFairUseUntil[id] = until
	} else if !until.After(now) {
		delete(s.zhipuFairUseUntil, id)
	}
	s.zhipuFairUseMu.Unlock()

	local := until.Sub(now)
	if local < 0 {
		local = 0
	}
	store, ok := s.tempUnschedCache.(zhipuFairUseStore)
	if !ok || (minimum == 0 && local > 0) {
		return local, nil
	}
	shared, err := store.ZhipuFairUseCooldown(ctx, id, minimum)
	if shared > local {
		return shared, err
	}
	return local, err
}

// zhipuFairUseRemaining reads the remaining hold without extending it. Selection
// and pool-capacity use it to keep new sessions off held accounts.
func (s *RateLimitService) zhipuFairUseRemaining(ctx context.Context, accountID int64) (time.Duration, error) {
	if s == nil {
		return 0, nil
	}
	return s.zhipuFairUseCooldown(ctx, accountID, 0)
}

func (s *RateLimitService) holdZhipuFairUse(ctx context.Context, account *Account, headers http.Header) {
	wait, err := s.zhipuFairUseCooldown(ctx, account.ID, zhipuFairUseDelay(headers, time.Now()))
	if err != nil {
		slog.Warn("zhipu_fair_use_persist_failed", "account_id", account.ID, "error", err)
	}
	slog.Info("zhipu_fair_use_backoff", "account_id", account.ID, "retry_after", wait)
}

func zhipuFairUseFailure(wait time.Duration, status int, message string) *UpstreamFailoverError {
	seconds := strconv.FormatInt(int64(math.Max(1, math.Ceil(wait.Seconds()))), 10)
	return &UpstreamFailoverError{
		StatusCode: status, ClientStatusCode: status, ClientMessage: message,
		Reason: ZhipuFairUseReason, NextAccountAction: NextAccountStop,
		ResponseHeaders: http.Header{"Retry-After": []string{seconds}},
	}
}

// Gate the selected identity at dispatch. Treating it as unschedulable would
// send the same session to a different subscription.
func (s *RateLimitService) zhipuFairUseBlock(ctx context.Context, account *Account) *UpstreamFailoverError {
	if s == nil || account == nil || !account.IsZhipu() {
		return nil
	}
	wait, err := s.zhipuFairUseCooldown(ctx, account.ID, 0)
	if wait > 0 {
		return zhipuFairUseFailure(wait, http.StatusTooManyRequests, zhipuFairUseMessage)
	}
	if err != nil {
		return zhipuFairUseFailure(30*time.Second, http.StatusServiceUnavailable, "Gateway could not verify the Zhipu cooldown. Retry later.")
	}
	return nil
}
