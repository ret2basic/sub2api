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
	ZhipuFairUseReason GatewayFailureReason = "zhipu_fair_use"
	// zhipuFairUseDefault 是上游没给 Retry-After、号也没停用时，1313 回给客户端的等待时间。
	// 2026-12-09 起第一次 1313 只让号进入单路，不停用，客户端过 30 秒重试、在网关里排队等这 1 路。
	zhipuFairUseDefault = zhipuRestrictedRetryAfter
	zhipuFairUseMessage = "Zhipu fair-use rate limit (1313). Retry after the indicated interval."
)

// 1313 冷却阶梯（2026-12-09，fuhrer 分支）。
//
// 智谱的 1313「使用模式不符合公平使用策略，请求频率已受到限制」是账号级的判定，一判就是好几天：
// payg-9 从 12-02 起、payg-10 从 12-04 起、payg-8 从 12-08 起，到 12-08 晚上仍在回 1313。
// 原先固定冷却 5 分钟（7e440647f），冷却一过，新会话又被派到这个号上，再吃一次 1313，
// 12-08 一天上游回了 185 次。往被限的号上接着发，智谱看到的是「持续不规范使用」，
// 下一步就是冻结。
//
// 现在按这个号 7 天内第几次被判（一次判定算一次，冷却期间陆续回来的 1313 不算新的一次）
// 冷却 1 小时、6 小时、24 小时，之后每次 24 小时；7 天内没再回 1313 就从头算。上游给了
// Retry-After 而且更长，就按上游的。偶发一次 1313 只损失 1 小时，真被限的号一天只试一次。
//
// 2026-12-09 复核后改为两段（zhipu_envelope.go）：1313 是把这个号的并发砍到约 1 路，不是整号不可用。
// 第一次 1313 只让号进入单路；单路时又回 1313，才按这个阶梯停用。
var zhipuFairUseLadder = []time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour}

// zhipuFairUseStrikeWindow 是阶梯计数的有效期：从最后一次被判算起，7 天没再被判就清零。
const zhipuFairUseStrikeWindow = 7 * 24 * time.Hour

// Passing zero reads the remaining hold. A positive duration can only extend it.
type zhipuFairUseStore interface {
	ZhipuFairUseCooldown(context.Context, int64, time.Duration) (time.Duration, error)
}

// zhipuFairUseStrikeStore 在 Redis 里原子地记一次判定并按阶梯冷却：号还在冷却就只按上游下限延长，
// 不加计数。返回冷却时长和 7 天内的判定次数。
type zhipuFairUseStrikeStore interface {
	ZhipuFairUseStrike(ctx context.Context, accountID int64, floor time.Duration, ladder []time.Duration, window time.Duration) (time.Duration, int64, error)
}

// zhipuFairUseLadderStep 返回第 strikes 次判定的冷却时长。
func zhipuFairUseLadderStep(strikes int64) time.Duration {
	if strikes < 1 {
		strikes = 1
	}
	if int(strikes) > len(zhipuFairUseLadder) {
		return zhipuFairUseLadder[len(zhipuFairUseLadder)-1]
	}
	return zhipuFairUseLadder[strikes-1]
}

func isZhipuFairUseLimit(account *Account, status int, body []byte) bool {
	return account != nil && account.IsZhipu() && status == http.StatusTooManyRequests &&
		gjson.GetBytes(body, "error.code").String() == "1313"
}

func zhipuFairUseDelay(headers http.Header, now time.Time) time.Duration {
	if floor := zhipuFairUseUpstreamFloor(headers, now); floor > 0 {
		return floor
	}
	return zhipuFairUseDefault
}

// zhipuFairUseUpstreamFloor 返回上游 Retry-After 要求的等待时间，没有或无效时返回 0。
func zhipuFairUseUpstreamFloor(headers http.Header, now time.Time) time.Duration {
	if reset := parseRetryAfterResetTime(headers, now); reset != nil && reset.After(now) {
		return reset.Sub(now)
	}
	return 0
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

// holdZhipuFairUse 处理一次上游 1313（2026-12-09 改为两段，见 zhipu_envelope.go）：
//   - 号在停用中（陆续回来的 1313）：只按上游下限延长，不加计数；单路有效期顺延到停用结束后 24 小时。
//   - 号在单路，而且进入单路已超过 zhipuRestrictedGrace：单路时也被拒，按阶梯停用（1 小时、6 小时、24 小时），
//     停用结束后回到单路，再观察 24 小时。
//   - 号在单路、刚进入不久：之前派出去的请求陆续回来的 1313，只刷新单路有效期。
//   - 号正常：进入单路，不停用。上游给了 Retry-After 就按它停一会儿，不算阶梯次数。
func (s *RateLimitService) holdZhipuFairUse(ctx context.Context, account *Account, headers http.Header) {
	s.observeZhipuFairUse1313(ctx, account)
	now := zhipuClock()
	floor := zhipuFairUseUpstreamFloor(headers, now)
	held, _ := s.zhipuFairUseRemaining(ctx, account.ID)
	restricted, since := s.zhipuRestrictedState(ctx, account.ID)
	switch {
	case held > 0:
		wait, _, err := s.zhipuFairUseStrike(ctx, account.ID, floor)
		if err != nil {
			slog.Warn("zhipu_fair_use_persist_failed", "account_id", account.ID, "error", err)
		}
		s.markZhipuRestricted(ctx, account.ID, wait+zhipuRestrictedTTL)
		slog.Warn("zhipu_fair_use_backoff", "account_id", account.ID, "retry_after", wait.Round(time.Second), "strikes_7d", 0)
	case restricted && now.Sub(since) >= zhipuRestrictedGrace:
		wait, strikes, err := s.zhipuFairUseStrike(ctx, account.ID, floor)
		if err != nil {
			slog.Warn("zhipu_fair_use_persist_failed", "account_id", account.ID, "error", err)
		}
		s.markZhipuRestricted(ctx, account.ID, wait+zhipuRestrictedTTL)
		slog.Warn("zhipu_fair_use_backoff", "account_id", account.ID, "retry_after", wait.Round(time.Second), "strikes_7d", strikes,
			"restricted_since", since.UTC().Format(time.RFC3339))
	default:
		entered := s.markZhipuRestricted(ctx, account.ID, zhipuRestrictedTTL)
		if floor > 0 {
			if _, err := s.zhipuFairUseCooldown(ctx, account.ID, floor); err != nil {
				slog.Warn("zhipu_fair_use_persist_failed", "account_id", account.ID, "error", err)
			}
		}
		event := "zhipu_fair_use_restricted"
		if restricted {
			event = "zhipu_fair_use_restricted_grace"
		}
		slog.Warn(event, "account_id", account.ID, "restricted_since", entered.UTC().Format(time.RFC3339),
			"upstream_retry_after", floor.Round(time.Second))
	}
}

// zhipuFairUseStrike 记一次 1313 判定。号已经在冷却时（同一次判定陆续回来的 1313）不加计数，
// 只按上游下限延长；否则计数加一，按阶梯冷却。本地表在 Redis 不可用时兜底，Redis 的结果更长就以它为准
// （网关重启后本地表是空的）。返回的 strikes 为 0 表示这次没加计数。
func (s *RateLimitService) zhipuFairUseStrike(ctx context.Context, id int64, floor time.Duration) (time.Duration, int64, error) {
	now := time.Now()
	s.zhipuFairUseMu.Lock()
	if s.zhipuFairUseUntil == nil {
		s.zhipuFairUseUntil = make(map[int64]time.Time)
	}
	if s.zhipuFairUseStrikes == nil {
		s.zhipuFairUseStrikes = make(map[int64][]time.Time)
	}
	var strikes int64
	until := s.zhipuFairUseUntil[id]
	if until.After(now) {
		if now.Add(floor).After(until) {
			until = now.Add(floor)
		}
	} else {
		recent := s.zhipuFairUseStrikes[id][:0]
		for _, at := range s.zhipuFairUseStrikes[id] {
			if now.Sub(at) < zhipuFairUseStrikeWindow {
				recent = append(recent, at)
			}
		}
		recent = append(recent, now)
		s.zhipuFairUseStrikes[id] = recent
		strikes = int64(len(recent))
		hold := zhipuFairUseLadderStep(strikes)
		if floor > hold {
			hold = floor
		}
		until = now.Add(hold)
	}
	s.zhipuFairUseUntil[id] = until
	s.zhipuFairUseMu.Unlock()
	hold := until.Sub(now)

	store, ok := s.tempUnschedCache.(zhipuFairUseStrikeStore)
	if !ok {
		if strikes > 0 {
			s.cacheZhipuFairUseStrikes(id, strikes)
		}
		return hold, strikes, nil
	}
	shared, sharedStrikes, err := store.ZhipuFairUseStrike(ctx, id, floor, zhipuFairUseLadder, zhipuFairUseStrikeWindow)
	if err != nil {
		if strikes > 0 {
			s.cacheZhipuFairUseStrikes(id, strikes)
		}
		return hold, strikes, err
	}
	if shared > hold {
		hold = shared
		s.zhipuFairUseMu.Lock()
		if deadline := now.Add(shared); deadline.After(s.zhipuFairUseUntil[id]) {
			s.zhipuFairUseUntil[id] = deadline
		}
		s.zhipuFairUseMu.Unlock()
	}
	// Redis 可用时以它的计数为准：本地表在网关重启后是空的，会把仍在冷却的号当成新的一次判定。
	if sharedStrikes > 0 {
		s.cacheZhipuFairUseStrikes(id, sharedStrikes)
	}
	return hold, sharedStrikes, nil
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
