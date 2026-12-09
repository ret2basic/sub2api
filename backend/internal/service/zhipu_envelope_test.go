package service

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

// 本包测试默认在非高峰时段跑：容量和槽位上限随智谱高峰时段变化，不钉住时钟的话，结果取决于跑测试的时刻。
// 时钟从一个周日上午开始随真实时间走。需要高峰或时间推移的测试自己换时钟，用 withZhipuClock。
var zhipuTestEpoch = time.Date(2026, 12, 6, 10, 0, 0, 0, zhipuPeakZone)

func init() {
	start := time.Now()
	zhipuClock = func() time.Time { return zhipuTestEpoch.Add(time.Since(start)) }
}

func withZhipuClock(t *testing.T, at func() time.Time) {
	t.Helper()
	prev := zhipuClock
	zhipuClock = at
	t.Cleanup(func() { zhipuClock = prev })
}

func fixedZhipuClock(t *testing.T, at time.Time) *time.Time {
	t.Helper()
	now := at
	withZhipuClock(t, func() time.Time { return now })
	return &now
}

func TestZhipuPeakAt(t *testing.T) {
	at := func(day, hour, minute int) time.Time {
		// 2026-12-07 是周一。
		return time.Date(2026, 12, day, hour, minute, 0, 0, zhipuPeakZone)
	}
	require.False(t, zhipuPeakAt(at(7, 13, 59)))
	require.True(t, zhipuPeakAt(at(7, 14, 0)))
	require.True(t, zhipuPeakAt(at(11, 17, 59)), "Friday afternoon")
	require.False(t, zhipuPeakAt(at(11, 18, 0)))
	require.False(t, zhipuPeakAt(at(12, 15, 0)), "Saturday")
	require.False(t, zhipuPeakAt(at(13, 15, 0)), "Sunday")
	// 换算成别的时区照样按北京时间判断：PST 周日 22:30 = 北京时间周一 14:30。
	pst := time.FixedZone("PST", -8*60*60)
	require.True(t, zhipuPeakAt(time.Date(2026, 12, 6, 22, 30, 0, 0, pst)))
}

func TestZhipuAccountTotalCap(t *testing.T) {
	limits := map[string]int{"glm-5.4": 2, "glm-5.3-flash": 1, "grok-4.7": 5}
	require.Equal(t, []string{"glm-5.3-flash", "glm-5.4"}, zhipuModelScopes(limits))
	require.Equal(t, 3, zhipuAccountTotalCap(limits, false))
	require.Equal(t, 2, zhipuAccountTotalCap(limits, true), "peak: each bucket minus one, at least one")
	require.Zero(t, zhipuAccountTotalCap(map[string]int{"grok-4.7": 5}, false))
	require.Equal(t, 1, zhipuPeakSlotCap(1))
	require.Equal(t, 2, zhipuPeakSlotCap(3))
}

func TestZhipuSlotEnvelope(t *testing.T) {
	cfg := &config.Config{}
	cfg.Gateway.Scheduling.ModelConcurrency = map[string]int{"glm-5.4": 2, "glm-5.3-flash": 1, "grok-4.7": 5}
	rl := &RateLimitService{}
	envelope := newZhipuSlotEnvelope(cfg, rl)
	require.NotNil(t, envelope)
	ctx := context.Background()

	siblings, total, ok := envelope(ctx, 7, "glm-5.4")
	require.True(t, ok)
	require.Equal(t, []string{"", "glm-5.3-flash"}, siblings, "the account-level bucket and the other glm bucket count too")
	require.Equal(t, 3, total)

	_, _, ok = envelope(ctx, 7, "grok-4.7")
	require.False(t, ok, "non-zhipu buckets keep their own cap only")
	_, _, ok = envelope(ctx, 7, "")
	require.False(t, ok)

	// 高峰时段合计跟着减。
	fixedZhipuClock(t, time.Date(2026, 12, 7, 15, 0, 0, 0, zhipuPeakZone))
	_, total, _ = envelope(ctx, 7, "glm-5.3-flash")
	require.Equal(t, 2, total)

	// 单路：全模型合计 1 路。
	rl.markZhipuRestricted(ctx, 7, zhipuRestrictedTTL)
	_, total, _ = envelope(ctx, 7, "glm-5.4")
	require.Equal(t, 1, total)
	_, total, _ = envelope(ctx, 8, "glm-5.4")
	require.Equal(t, 2, total, "other accounts are unaffected")

	require.Nil(t, newZhipuSlotEnvelope(&config.Config{}, rl), "no zhipu buckets, no envelope")
}

// 第一次 1313 只让号进入单路，不停用；进入单路后 2 分钟内陆续回来的 1313 不升级；
// 单路时又回 1313 才按阶梯停用，停用结束后回到单路。
func TestHoldZhipuFairUseTwoStage(t *testing.T) {
	ctx := context.Background()
	account := &Account{ID: 9, Platform: PlatformZhipu}
	rl := &RateLimitService{}
	now := fixedZhipuClock(t, zhipuTestEpoch)

	rl.holdZhipuFairUse(ctx, account, nil)
	restricted, since := rl.zhipuRestrictedState(ctx, 9)
	require.True(t, restricted)
	require.Equal(t, *now, since)
	held, _ := rl.zhipuFairUseRemaining(ctx, 9)
	require.Zero(t, held, "the first 1313 does not hold the account")

	// 1 分钟后又回一次：是之前派出去的请求，不升级。
	*now = now.Add(time.Minute)
	rl.holdZhipuFairUse(ctx, account, nil)
	held, _ = rl.zhipuFairUseRemaining(ctx, 9)
	require.Zero(t, held)
	_, since = rl.zhipuRestrictedState(ctx, 9)
	require.Equal(t, zhipuTestEpoch, since, "the entry time is kept")

	// 进入单路 3 分钟后再回 1313：单路时也被拒，停用 1 小时（阶梯第一级）。
	*now = now.Add(2 * time.Minute)
	rl.holdZhipuFairUse(ctx, account, nil)
	held, _ = rl.zhipuFairUseRemaining(ctx, 9)
	require.InDelta(t, time.Hour.Seconds(), held.Seconds(), 2)
	rl.zhipuFairUseMu.Lock()
	until := rl.zhipuRestricted[9].until
	rl.zhipuFairUseMu.Unlock()
	require.WithinDuration(t, now.Add(time.Hour+zhipuRestrictedTTL), until, 2*time.Second,
		"single-lane outlives the hold by 24 hours")

	// 停用期间陆续回来的 1313 不加计数。
	rl.holdZhipuFairUse(ctx, account, nil)
	rl.zhipuFairUseMu.Lock()
	require.Len(t, rl.zhipuFairUseStrikes[9], 1)
	rl.zhipuFairUseMu.Unlock()

	// 单路 24 小时没有新的 1313 就解除。
	expireZhipuFairUse(rl, 9)
	*now = now.Add(time.Hour + zhipuRestrictedTTL + time.Minute)
	restricted, _ = rl.zhipuRestrictedState(ctx, 9)
	require.False(t, restricted)
}

// 上游给了 Retry-After 的第一次 1313：按上游的时间停一会儿，不算阶梯次数。
func TestHoldZhipuFairUseFirstStrikeHonoursUpstreamRetryAfter(t *testing.T) {
	ctx := context.Background()
	rl := &RateLimitService{}
	fixedZhipuClock(t, zhipuTestEpoch)
	rl.holdZhipuFairUse(ctx, &Account{ID: 4, Platform: PlatformZhipu}, http.Header{"Retry-After": {"600"}})
	held, _ := rl.zhipuFairUseRemaining(ctx, 4)
	require.InDelta(t, (10 * time.Minute).Seconds(), held.Seconds(), 2)
	rl.zhipuFairUseMu.Lock()
	require.Empty(t, rl.zhipuFairUseStrikes[4], "no ladder strike")
	rl.zhipuFairUseMu.Unlock()
	restricted, _ := rl.zhipuRestrictedState(ctx, 4)
	require.True(t, restricted)
}

// zhipuRestrictedStoreStub 是 Redis 单路表的桩。
type zhipuRestrictedStoreStub struct {
	TempUnschedCache

	since     map[int64]time.Time
	remaining map[int64]time.Duration
	reads     int
}

func (s *zhipuRestrictedStoreStub) ZhipuRestrictedGet(_ context.Context, id int64) (time.Time, time.Duration, error) {
	s.reads++
	return s.since[id], s.remaining[id], nil
}

func (s *zhipuRestrictedStoreStub) ZhipuRestrictedMark(_ context.Context, id int64, since time.Time, ttl time.Duration) (time.Time, time.Duration, error) {
	if s.since == nil {
		s.since = map[int64]time.Time{}
		s.remaining = map[int64]time.Duration{}
	}
	if prev, ok := s.since[id]; !ok || prev.IsZero() {
		s.since[id] = since
	}
	if ttl > s.remaining[id] {
		s.remaining[id] = ttl
	}
	return s.since[id], s.remaining[id], nil
}

// 网关重启后本地表是空的：从 Redis 读回单路状态，之后 30 秒内用本地缓存。
func TestZhipuRestrictedStateReadsRedisAfterRestart(t *testing.T) {
	ctx := context.Background()
	now := fixedZhipuClock(t, zhipuTestEpoch)
	entered := zhipuTestEpoch.Add(-5 * time.Hour)
	store := &zhipuRestrictedStoreStub{
		since:     map[int64]time.Time{20: entered},
		remaining: map[int64]time.Duration{20: 19 * time.Hour},
	}
	rl := &RateLimitService{tempUnschedCache: store}
	restricted, since := rl.zhipuRestrictedState(ctx, 20)
	require.True(t, restricted)
	require.Equal(t, entered, since)
	restricted, _ = rl.zhipuRestrictedState(ctx, 21)
	require.False(t, restricted)
	require.Equal(t, 2, store.reads)

	rl.zhipuRestrictedState(ctx, 20)
	require.Equal(t, 2, store.reads, "cached for 30 seconds")
	*now = now.Add(31 * time.Second)
	rl.zhipuRestrictedState(ctx, 20)
	require.Equal(t, 3, store.reads)

	// 已在单路很久的号再回 1313：直接升级为停用。
	rl.holdZhipuFairUse(ctx, &Account{ID: 20, Platform: PlatformZhipu}, nil)
	held, _ := rl.zhipuFairUseRemaining(ctx, 20)
	require.InDelta(t, time.Hour.Seconds(), held.Seconds(), 2)
	require.Equal(t, entered, store.since[20], "Redis keeps the original entry time")
}

// 新会话不选单路的号；已绑定的会话照旧用自己的号；能用的号全在单路或停用时，新会话落到单路的号上。
func TestZhipuNewSessionSkipsRestrictedAccount(t *testing.T) {
	ctx := context.Background()
	rl := &RateLimitService{}
	rl.markZhipuRestricted(ctx, 1, zhipuRestrictedTTL)
	svc := &OpenAIGatewayService{rateLimitService: rl}

	pick := func(order ...int64) func(map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
		return func(excluded map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
			for _, id := range order {
				if _, skip := excluded[id]; !skip {
					return &AccountSelectionResult{Account: zhipuAccount(id), Acquired: true}, OpenAIAccountScheduleDecision{}, nil
				}
			}
			return nil, OpenAIAccountScheduleDecision{}, nil
		}
	}

	selection, _, err := svc.avoidZhipuFairUseHolds(ctx, nil, pick(1, 2))
	require.NoError(t, err)
	require.Equal(t, int64(2), selection.Account.ID)

	// 1 号单路、2 号停用：新会话去 1 号排队用那 1 路，而不是去停用的 2 号。
	rl.zhipuFairUseUntil = map[int64]time.Time{2: time.Now().Add(time.Hour)}
	selection, _, err = svc.avoidZhipuFairUseHolds(ctx, nil, pick(2, 1))
	require.NoError(t, err)
	require.Equal(t, int64(1), selection.Account.ID)

	// 已绑定 1 号的会话照旧用 1 号。
	sticky := func(map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
		return &AccountSelectionResult{Account: zhipuAccount(1), Acquired: true}, OpenAIAccountScheduleDecision{StickySessionHit: true}, nil
	}
	selection, _, err = svc.avoidZhipuFairUseHolds(ctx, nil, sticky)
	require.NoError(t, err)
	require.Equal(t, int64(1), selection.Account.ID)
}

// 高峰时段每个智谱分桶减 1；非智谱号不受影响。
func TestOpenAIModelSlotLimitPeak(t *testing.T) {
	cfg := config.GatewaySchedulingConfig{ModelConcurrency: map[string]int{"glm-5.4": 2, "glm-5.3-flash": 1, "grok-4.7": 5}}
	zhipu := &Account{ID: 1, Platform: PlatformZhipu, Concurrency: 3}
	grok := &Account{ID: 2, Platform: PlatformGrok, Concurrency: 5}

	cap, scope := openAIModelSlotLimit(cfg, zhipu, "glm-5.4")
	require.Equal(t, 2, cap)
	require.Equal(t, "glm-5.4", scope)

	fixedZhipuClock(t, time.Date(2026, 12, 8, 16, 0, 0, 0, zhipuPeakZone))
	cap, _ = openAIModelSlotLimit(cfg, zhipu, "glm-5.4")
	require.Equal(t, 1, cap)
	cap, _ = openAIModelSlotLimit(cfg, zhipu, "glm-5.3-flash")
	require.Equal(t, 1, cap)
	cap, _ = openAIModelSlotLimit(cfg, grok, "grok-4.7")
	require.Equal(t, 5, cap)
}

// pool-capacity：单路的号不算可用容量、列出 ID；高峰时段按减过的上限算；智谱分组给出 zhipu_peak。
func TestGroupCapacityRestrictedAndPeak(t *testing.T) {
	ctx := context.Background()
	cache := newScopedCapacityCache()
	repo := &scopedCapacityAccountRepoStub{accounts: []Account{
		{ID: 1, Concurrency: 3, Platform: PlatformZhipu},
		{ID: 2, Concurrency: 3, Platform: PlatformZhipu},
		{ID: 3, Concurrency: 3, Platform: PlatformZhipu},
	}}
	rl := &RateLimitService{}
	rl.markZhipuRestricted(ctx, 2, zhipuRestrictedTTL)
	svc := NewGroupCapacityService(repo, nil, NewConcurrencyService(cache), nil, nil)
	svc.SetModelConcurrency(map[string]int{"glm-5.4": 2, "glm-5.3-flash": 1})
	svc.SetZhipuFairUseHoldReader(rl)

	summary, err := svc.GetGroupCapacityByID(ctx, 9)
	require.NoError(t, err)
	require.Equal(t, 6, summary.ConcurrencyMax)
	require.Equal(t, map[string]int{"glm-5.4": 4, "glm-5.3-flash": 2}, summary.ConcurrencyMaxByModel)
	require.Equal(t, []int64{2}, summary.FairUseRestrictedAccounts)
	require.Zero(t, summary.FairUseHeldAccounts)
	require.NotNil(t, summary.ZhipuPeak)
	require.False(t, *summary.ZhipuPeak)

	// 高峰：每号合计 2、glm-5.4 每号 1。
	fixedZhipuClock(t, time.Date(2026, 12, 9, 15, 0, 0, 0, zhipuPeakZone))
	rl.markZhipuRestricted(ctx, 2, zhipuRestrictedTTL)
	summary, err = svc.GetGroupCapacityByID(ctx, 9)
	require.NoError(t, err)
	require.Equal(t, 4, summary.ConcurrencyMax)
	require.Equal(t, map[string]int{"glm-5.4": 2, "glm-5.3-flash": 2}, summary.ConcurrencyMaxByModel)
	require.True(t, *summary.ZhipuPeak)

	// 非智谱分组不给 zhipu_peak。
	grokRepo := &scopedCapacityAccountRepoStub{accounts: []Account{{ID: 5, Concurrency: 5, Platform: PlatformGrok}}}
	grokSvc := NewGroupCapacityService(grokRepo, nil, NewConcurrencyService(cache), nil, nil)
	summary, err = grokSvc.GetGroupCapacityByID(ctx, 16)
	require.NoError(t, err)
	require.Nil(t, summary.ZhipuPeak)
	require.Nil(t, summary.FairUseRestrictedAccounts)
}

// 1313 回给客户端的 Retry-After：号没停用时是 30 秒（上游给得更长就按上游）；号在停用就是剩余停用时间。
func TestZhipuFairUseClientRetryAfter(t *testing.T) {
	require.Equal(t, 30*time.Second, zhipuFairUseDelay(nil, time.Now()))
	rl := &RateLimitService{zhipuFairUseUntil: map[int64]time.Time{}}
	svc := &OpenAIGatewayService{rateLimitService: rl}
	account := &Account{ID: 3, Platform: PlatformZhipu}
	body := []byte(`{"error":{"code":"1313","message":"fair use"}}`)

	failure := svc.newOpenAIAccountFailoverError(account, http.StatusTooManyRequests, http.Header{}, body, "fair use", false, false)
	require.Equal(t, "30", failure.ResponseHeaders.Get("Retry-After"))
	require.Equal(t, NextAccountStop, failure.NextAccountAction)

	rl.zhipuFairUseUntil[3] = time.Now().Add(time.Hour)
	failure = svc.newOpenAIAccountFailoverError(account, http.StatusTooManyRequests, http.Header{}, body, "fair use", false, false)
	require.InDelta(t, 3600, mustAtoi(t, failure.ResponseHeaders.Get("Retry-After")), 2)
}

func mustAtoi(t *testing.T, s string) float64 {
	t.Helper()
	var n int
	for _, r := range s {
		require.True(t, r >= '0' && r <= '9', "not a number: %q", s)
		n = n*10 + int(r-'0')
	}
	return float64(n)
}
