package service

import (
	"context"
	"log/slog"
	"sort"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

// 智谱号的在途包络（2026-12-09，fuhrer 分支）。
//
// 网关库 12-01～12-04（北京时间）的数据：请求发起时这个号上另有 0～3 路在途，53,440 次里只有 6 次 1302；
// 另有 4 路时 0.13%，5 路时 1.11%。1302 跟的是这个号全模型合计的在途数，不分 glm-5.4 和 Flash，
// 每分钟发起多少次没有关系（保号期每号每分钟发起 17～33 次、在途不超过 3 路，1302、1313 都是 0）。
// 原先每个模型各有一个分桶，各桶的上限相加才是这个号的合计，换模型就能叠加上去。现在智谱号在任一
// 模型分桶占槽时，同时检查这个号所有分桶加起来的在途数（AcquireAccountSlotEnvelope）。
//
// 工作日 14:00～18:00（北京时间）是智谱的高峰，额度按 1 倍扣，其余时段 0.5 倍。11-20～12-08 的数据里，
// 高峰时段每千次请求 1302 是 4.67 次、1305 是 4.03 次，其余时段是 0.71 次和 0.65 次。高峰时段每个
// 模型分桶的上限减 1（最少 1），合计跟着减。
//
// 1313（公平使用限流）不是整号停用，而是把这个号的并发砍到约 1 路：374 次 1313 里有 356 次发生在
// 这个号上恰好另有 1 路在途时；受限期间成功的 1,136 次请求里，1,105 次发起时号上没有别的请求。
// 所以第一次 1313 后，这个号进入「单路」：全模型合计 1 路，不接新会话，已绑定的会话排队用这 1 路。
// 单路时又回 1313，才按阶梯整号停用（zhipuFairUseStrike）。单路状态 24 小时没有新的 1313 就解除。
// 刚进入单路时，之前派出去的请求可能陆续回 1313，进入单路后 zhipuRestrictedGrace 以内的 1313 不升级。

const (
	// zhipuRestrictedTTL 是单路状态的有效期，每次 1313 刷新。
	zhipuRestrictedTTL = 24 * time.Hour
	// zhipuRestrictedGrace：进入单路后这段时间内回来的 1313 来自之前派出去的请求，不算单路时被拒。
	// 1313 在请求开始时就回（HTTP 429），不会拖到流式输出之后；单路的槽位要等这个号所有在途请求结束才放行。
	zhipuRestrictedGrace = 2 * time.Minute
	// zhipuRestrictedRecheck 是本地缓存单路状态的时长，超过就回 Redis 读一次（网关重启后本地表是空的）。
	zhipuRestrictedRecheck = 30 * time.Second
	// zhipuRestrictedRetryAfter 是第一次 1313 时给客户端的 Retry-After。号没有停用，客户端过一会儿
	// 重试，请求在网关里排队等这 1 路。
	zhipuRestrictedRetryAfter = 30 * time.Second
)

// zhipuClock 供测试替换。
var zhipuClock = time.Now

// zhipuPeakZone 是智谱高峰时段使用的时区（UTC+8，没有夏令时）。
var zhipuPeakZone = time.FixedZone("UTC+8", 8*60*60)

// zhipuPeakAt 判断 t 是否在智谱的高峰时段：周一至周五 14:00～18:00（UTC+8）。节假日不另算。
func zhipuPeakAt(t time.Time) bool {
	local := t.In(zhipuPeakZone)
	switch local.Weekday() {
	case time.Saturday, time.Sunday:
		return false
	}
	hour := local.Hour()
	return hour >= 14 && hour < 18
}

// zhipuPeakSlotCap 是高峰时段的分桶上限：减 1，最少 1。
func zhipuPeakSlotCap(limit int) int {
	if limit > 1 {
		return limit - 1
	}
	return limit
}

// isZhipuModelScope 判断分桶是不是智谱模型（glm-*）。
func isZhipuModelScope(scope string) bool {
	platform, ok := DetectModelPlatform(scope)
	return ok && platform == PlatformZhipu
}

// zhipuModelScopes 返回 model_concurrency 里的智谱模型分桶，按名字排序。
func zhipuModelScopes(modelConcurrency map[string]int) []string {
	var scopes []string
	for scope, limit := range modelConcurrency {
		if limit > 0 && isZhipuModelScope(scope) {
			scopes = append(scopes, scope)
		}
	}
	sort.Strings(scopes)
	return scopes
}

// zhipuAccountTotalCap 是一个正常状态的智谱号全模型合计的在途上限：各智谱分桶上限之和，高峰时段按减过的上限算。
// 没有配置智谱分桶时返回 0（不设合计上限）。
func zhipuAccountTotalCap(modelConcurrency map[string]int, peak bool) int {
	total := 0
	for _, scope := range zhipuModelScopes(modelConcurrency) {
		limit := modelConcurrency[scope]
		if peak {
			limit = zhipuPeakSlotCap(limit)
		}
		total += limit
	}
	return total
}

// AccountSlotEnvelope 给出一个账号在某个分桶占槽时，还要一起计数的其他分桶和这些分桶加起来的上限。
// ok=false 表示这个分桶不受合计上限约束。
type AccountSlotEnvelope func(ctx context.Context, accountID int64, scope string) (siblings []string, totalCap int, ok bool)

// newZhipuSlotEnvelope 为智谱模型分桶生成合计上限：
//   - 配置了 gateway.scheduling.zhipu_envelope 时按账号自适应包络计算（单路 1、7 天有 1313 记录封顶 recovery_cap、
//     其余按非高峰/高峰动态上限 C(account)）；
//   - 未配置时保持旧规则（各智谱分桶上限之和，高峰每桶减 1；单路 1）。
// 兄弟分桶包括账号级桶（不在 model_concurrency 里的模型落在那里）。
func newZhipuSlotEnvelope(cfg *config.Config, rateLimit *RateLimitService) AccountSlotEnvelope {
	if cfg == nil {
		return nil
	}
	modelConcurrency := cfg.Gateway.Scheduling.ModelConcurrency
	envelopeCfg := cfg.Gateway.Scheduling.ZhipuEnvelope
	scopes := zhipuModelScopes(modelConcurrency)
	if len(scopes) == 0 {
		return nil
	}
	return func(ctx context.Context, accountID int64, scope string) ([]string, int, bool) {
		found := false
		siblings := make([]string, 0, len(scopes))
		siblings = append(siblings, "")
		for _, s := range scopes {
			if s == scope {
				found = true
				continue
			}
			siblings = append(siblings, s)
		}
		if !found {
			return nil, 0, false
		}
		total := rateLimit.zhipuEffectiveTotalCap(ctx, accountID, modelConcurrency, envelopeCfg)
		return siblings, total, true
	}
}

// newZhipuSlotEnvelopeObserver 返回带合计上限占槽的观察回调，供自适应控制器识别账号是否触顶满载。
func newZhipuSlotEnvelopeObserver(cfg *config.Config, rateLimit *RateLimitService) AccountSlotEnvelopeObserver {
	if cfg == nil || rateLimit == nil || !resolveZhipuEnvelopeConfig(cfg.Gateway.Scheduling.ZhipuEnvelope).enabled {
		return nil
	}
	return rateLimit.observeZhipuEnvelopeAcquire
}

// zhipuRestrictedEntry 是本地缓存的单路状态。
type zhipuRestrictedEntry struct {
	since     time.Time
	until     time.Time
	checkedAt time.Time
}

// zhipuRestrictedStore 在 Redis 里保存单路状态，网关重启后接着用。
type zhipuRestrictedStore interface {
	// ZhipuRestrictedGet 返回进入单路的时间和剩余时长；不在单路时 remaining 为 0。
	ZhipuRestrictedGet(ctx context.Context, accountID int64) (since time.Time, remaining time.Duration, err error)
	// ZhipuRestrictedMark 进入或延长单路：保留更早的进入时间，有效期取更长的一个。返回存下来的值。
	ZhipuRestrictedMark(ctx context.Context, accountID int64, since time.Time, ttl time.Duration) (time.Time, time.Duration, error)
}

// zhipuRestrictedState 返回这个号是否在单路状态，以及进入单路的时间。读 Redis 出错时按本地记录算。
func (s *RateLimitService) zhipuRestrictedState(ctx context.Context, accountID int64) (bool, time.Time) {
	if s == nil {
		return false, time.Time{}
	}
	now := zhipuClock()
	s.zhipuFairUseMu.Lock()
	entry, cached := s.zhipuRestricted[accountID]
	s.zhipuFairUseMu.Unlock()
	store, hasStore := s.tempUnschedCache.(zhipuRestrictedStore)
	if (cached && now.Sub(entry.checkedAt) < zhipuRestrictedRecheck) || !hasStore {
		return entry.until.After(now), entry.since
	}
	since, remaining, err := store.ZhipuRestrictedGet(ctx, accountID)
	if err != nil {
		slog.Warn("zhipu_restricted.read_failed", "account_id", accountID, "error", err)
		return entry.until.After(now), entry.since
	}
	s.zhipuFairUseMu.Lock()
	if s.zhipuRestricted == nil {
		s.zhipuRestricted = make(map[int64]zhipuRestrictedEntry)
	}
	merged := s.zhipuRestricted[accountID]
	if remaining > 0 {
		if until := now.Add(remaining); until.After(merged.until) {
			merged.until = until
		}
		if merged.since.IsZero() || (!since.IsZero() && since.Before(merged.since)) {
			merged.since = since
		}
	}
	if !merged.until.After(now) {
		merged = zhipuRestrictedEntry{}
	}
	merged.checkedAt = now
	s.zhipuRestricted[accountID] = merged
	s.zhipuFairUseMu.Unlock()
	return merged.until.After(now), merged.since
}

// markZhipuRestricted 让这个号进入（或继续）单路，有效期至少 ttl。返回进入单路的时间。
func (s *RateLimitService) markZhipuRestricted(ctx context.Context, accountID int64, ttl time.Duration) time.Time {
	now := zhipuClock()
	s.zhipuFairUseMu.Lock()
	if s.zhipuRestricted == nil {
		s.zhipuRestricted = make(map[int64]zhipuRestrictedEntry)
	}
	entry := s.zhipuRestricted[accountID]
	if !entry.until.After(now) {
		entry = zhipuRestrictedEntry{since: now}
	}
	if until := now.Add(ttl); until.After(entry.until) {
		entry.until = until
	}
	entry.checkedAt = now
	s.zhipuRestricted[accountID] = entry
	s.zhipuFairUseMu.Unlock()

	store, ok := s.tempUnschedCache.(zhipuRestrictedStore)
	if !ok {
		return entry.since
	}
	since, remaining, err := store.ZhipuRestrictedMark(ctx, accountID, entry.since, entry.until.Sub(now))
	if err != nil {
		slog.Warn("zhipu_restricted.persist_failed", "account_id", accountID, "error", err)
		return entry.since
	}
	s.zhipuFairUseMu.Lock()
	stored := s.zhipuRestricted[accountID]
	if !since.IsZero() && since.Before(stored.since) {
		stored.since = since
	}
	if until := now.Add(remaining); until.After(stored.until) {
		stored.until = until
	}
	s.zhipuRestricted[accountID] = stored
	s.zhipuFairUseMu.Unlock()
	return stored.since
}

// zhipuRestrictedFor 是选号时用的单路判断：非智谱号、没注入限流服务时为 false。
func (s *OpenAIGatewayService) zhipuRestrictedFor(ctx context.Context, account *Account) bool {
	if s == nil || s.rateLimitService == nil || account == nil || !account.IsZhipu() {
		return false
	}
	restricted, _ := s.rateLimitService.zhipuRestrictedState(ctx, account.ID)
	return restricted
}
