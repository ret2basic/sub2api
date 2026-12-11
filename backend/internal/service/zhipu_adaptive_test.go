package service

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type zhipuAdaptiveStoreStub struct {
	mu      sync.Mutex
	strikes map[int64]int64
	states  map[int64][]byte
	holds   map[int64]time.Time
	restr   map[int64]time.Time
}

func newZhipuAdaptiveStoreStub() *zhipuAdaptiveStoreStub {
	return &zhipuAdaptiveStoreStub{
		strikes: map[int64]int64{},
		states:  map[int64][]byte{},
		holds:   map[int64]time.Time{},
		restr:   map[int64]time.Time{},
	}
}

func (s *zhipuAdaptiveStoreStub) SetTempUnsched(context.Context, int64, *TempUnschedState) error {
	return nil
}
func (s *zhipuAdaptiveStoreStub) GetTempUnsched(context.Context, int64) (*TempUnschedState, error) {
	return nil, nil
}
func (s *zhipuAdaptiveStoreStub) DeleteTempUnsched(context.Context, int64) error { return nil }

func (s *zhipuAdaptiveStoreStub) ZhipuFairUseStrikes(_ context.Context, accountID int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.strikes[accountID], nil
}

func (s *zhipuAdaptiveStoreStub) ZhipuEnvelopeStateGet(_ context.Context, accountID int64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw := s.states[accountID]
	if raw == nil {
		return nil, nil
	}
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return cp, nil
}

func (s *zhipuAdaptiveStoreStub) ZhipuEnvelopeStateSet(_ context.Context, accountID int64, payload []byte, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]byte, len(payload))
	copy(cp, payload)
	s.states[accountID] = cp
	return nil
}

func newTestAdaptiveRateLimit(store TempUnschedCache) (*RateLimitService, *config.Config) {
	cfg := &config.Config{}
	cfg.Gateway.Scheduling.ModelConcurrency = map[string]int{
		"glm-5.4":       2,
		"glm-5.3-flash": 5,
	}
	counted := []string{"glm-5.4"}
	cfg.Gateway.Scheduling.ModelConcurrencyCounted = &counted
	cfg.Gateway.Scheduling.ZhipuEnvelope = config.ZhipuEnvelopeConfig{
		TotalInitial:          4,
		TotalMin:              2,
		TotalMax:              5,
		PeakTotalInitial:      2,
		PeakTotalMin:          2,
		PeakTotalMax:          3,
		RecoveryCap:           2,
		BrakeCooldownMinutes:  30,
		BrakeDebounceSeconds:  30,
		OverloadFreezeMinutes: 15,
		ProbeWindowMinutes:    60,
		ProbeMinSuccesses:     200,
	}
	return &RateLimitService{cfg: cfg, tempUnschedCache: store}, cfg
}

func TestZhipuAdaptiveEnvelopeStepUpRequiresSaturationAndCleanWindow(t *testing.T) {
	store := newZhipuAdaptiveStoreStub()
	rl, cfg := newTestAdaptiveRateLimit(store)
	ctx := context.Background()
	acc := &Account{ID: 3, Platform: PlatformZhipu}
	now := fixedZhipuClock(t, zhipuTestEpoch)

	capOf := func() int {
		return rl.zhipuEffectiveTotalCap(ctx, acc.ID, cfg.Gateway.Scheduling.ModelConcurrency, cfg.Gateway.Scheduling.ZhipuEnvelope)
	}
	require.Equal(t, 4, capOf())

	// 没触顶满载：即便连续 90 分钟 250 次成功也不瞎升档。
	for i := 0; i < 250; i++ {
		if i == 125 {
			*now = now.Add(90 * time.Minute)
		}
		rl.observeZhipuUpstreamSuccess(ctx, acc)
	}
	require.Equal(t, 4, capOf(), "idle account must not ramp up without saturation")

	// 触顶满载一次后，还差成功数时不升档，达标后立刻升到 5 并持久化。
	*now = now.Add(time.Minute)
	rl.observeZhipuEnvelopeAcquire(acc.ID, "glm-5.3-flash", true, 4, 4)
	// 重置窗口内累计时间：前面已经过了 90 分钟，满足时长和 250 次成功，再补 1 次成功即触发升档。
	rl.observeZhipuUpstreamSuccess(ctx, acc)
	require.Equal(t, 5, capOf())
	raw, err := store.ZhipuEnvelopeStateGet(ctx, acc.ID)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"offpeak_cap":5`)

	// 硬顶 5 绝不突破。
	rl.observeZhipuEnvelopeAcquire(acc.ID, "glm-5.3-flash", true, 5, 5)
	*now = now.Add(2 * time.Hour)
	for i := 0; i < 250; i++ {
		rl.observeZhipuUpstreamSuccess(ctx, acc)
	}
	require.Equal(t, 5, capOf(), "must never exceed TotalMax")
}

func TestZhipuAdaptiveEnvelopeBrake1302AndDebounce(t *testing.T) {
	store := newZhipuAdaptiveStoreStub()
	rl, cfg := newTestAdaptiveRateLimit(store)
	ctx := context.Background()
	acc := &Account{ID: 4, Platform: PlatformZhipu}
	now := fixedZhipuClock(t, zhipuTestEpoch)

	capOf := func() int {
		return rl.zhipuEffectiveTotalCap(ctx, acc.ID, cfg.Gateway.Scheduling.ModelConcurrency, cfg.Gateway.Scheduling.ZhipuEnvelope)
	}

	// 先升到 5。
	rl.observeZhipuEnvelopeAcquire(acc.ID, "glm-5.3-flash", true, 4, 4)
	for i := 0; i < 199; i++ {
		rl.observeZhipuUpstreamSuccess(ctx, acc)
	}
	*now = now.Add(61 * time.Minute)
	rl.observeZhipuUpstreamSuccess(ctx, acc)
	require.Equal(t, 5, capOf())

	// 第一次 1302：5 -> 4。
	rl.observeZhipuRateLimit1302(ctx, acc)
	require.Equal(t, 4, capOf())

	// 10 秒内又回来 1302（在途突发去重）：不连减。
	*now = now.Add(10 * time.Second)
	rl.observeZhipuRateLimit1302(ctx, acc)
	require.Equal(t, 4, capOf(), "in-flight burst within debounce must not double decrement")

	// 40 秒后再回来 1302：4 -> 3。
	*now = now.Add(40 * time.Second)
	rl.observeZhipuRateLimit1302(ctx, acc)
	require.Equal(t, 3, capOf())

	// 40 秒后再来 1302：3 -> 2，触底 TotalMin=2。
	*now = now.Add(40 * time.Second)
	rl.observeZhipuRateLimit1302(ctx, acc)
	require.Equal(t, 2, capOf())
	*now = now.Add(40 * time.Second)
	rl.observeZhipuRateLimit1302(ctx, acc)
	require.Equal(t, 2, capOf(), "must not drop below TotalMin")

	// 30 分钟冷却期内满载+成功不计入升档。
	*now = now.Add(10 * time.Minute)
	rl.observeZhipuEnvelopeAcquire(acc.ID, "glm-5.3-flash", true, 2, 2)
	for i := 0; i < 250; i++ {
		rl.observeZhipuUpstreamSuccess(ctx, acc)
	}
	require.Equal(t, 2, capOf())

	// 冷却结束（再过 21 分钟）后，经过 60 分钟干净满载窗口：2 -> 3。
	*now = now.Add(21 * time.Minute)
	rl.observeZhipuEnvelopeAcquire(acc.ID, "glm-5.3-flash", true, 2, 2)
	for i := 0; i < 199; i++ {
		rl.observeZhipuUpstreamSuccess(ctx, acc)
	}
	*now = now.Add(61 * time.Minute)
	rl.observeZhipuUpstreamSuccess(ctx, acc)
	require.Equal(t, 3, capOf())
}

func TestZhipuAdaptiveEnvelopeOverload1305AbortsProbingWithoutCrushingBaseline(t *testing.T) {
	store := newZhipuAdaptiveStoreStub()
	rl, cfg := newTestAdaptiveRateLimit(store)
	ctx := context.Background()
	acc := &Account{ID: 6, Platform: PlatformZhipu}
	now := fixedZhipuClock(t, zhipuTestEpoch)

	capOf := func() int {
		return rl.zhipuEffectiveTotalCap(ctx, acc.ID, cfg.Gateway.Scheduling.ModelConcurrency, cfg.Gateway.Scheduling.ZhipuEnvelope)
	}

	// 升到 5（高于初始基线 4）。
	rl.observeZhipuEnvelopeAcquire(acc.ID, "glm-5.3-flash", true, 4, 4)
	*now = now.Add(61 * time.Minute)
	for i := 0; i < 200; i++ {
		rl.observeZhipuUpstreamSuccess(ctx, acc)
	}
	require.Equal(t, 5, capOf())

	// 1305 过载：撤回探顶 5 -> 4。
	require.True(t, isZhipuOverload1305(acc, 529, []byte(`{"error":{"code":"1305","message":"该模型当前访问量过大"}}`)))
	require.True(t, isZhipuOverload1305(acc, http.StatusTooManyRequests, []byte(`{"error":{"code":"1305"}}`)))
	rl.observeZhipuOverload1305(ctx, acc)
	require.Equal(t, 4, capOf())

	// 已经在基线 4 时再来 1305：只冻结升档，不把基线压垮。
	*now = now.Add(time.Minute)
	rl.observeZhipuOverload1305(ctx, acc)
	require.Equal(t, 4, capOf())
}

func TestZhipuAdaptiveEnvelopePeakOffpeakAndRecoveryCap(t *testing.T) {
	store := newZhipuAdaptiveStoreStub()
	rl, cfg := newTestAdaptiveRateLimit(store)
	ctx := context.Background()
	acc := &Account{ID: 14, Platform: PlatformZhipu}
	// 周一 11:00 北京时间（非高峰）。
	now := fixedZhipuClock(t, time.Date(2026, 12, 7, 11, 0, 0, 0, zhipuPeakZone))

	capOf := func(id int64) int {
		return rl.zhipuEffectiveTotalCap(ctx, id, cfg.Gateway.Scheduling.ModelConcurrency, cfg.Gateway.Scheduling.ZhipuEnvelope)
	}

	// 非高峰升到 5。
	rl.observeZhipuEnvelopeAcquire(acc.ID, "glm-5.3-flash", true, 4, 4)
	*now = now.Add(65 * time.Minute)
	for i := 0; i < 200; i++ {
		rl.observeZhipuUpstreamSuccess(ctx, acc)
	}
	require.Equal(t, 5, capOf(acc.ID))

	// 进入高峰（14:05 北京时间）：立刻落到 peak_initial=2。
	*now = time.Date(2026, 12, 7, 14, 5, 0, 0, zhipuPeakZone)
	require.Equal(t, 2, capOf(acc.ID))

	// 高峰满载干净 65 分钟后，最多升到 peak_max=3。
	rl.observeZhipuEnvelopeAcquire(acc.ID, "glm-5.3-flash", true, 2, 2)
	for i := 0; i < 199; i++ {
		rl.observeZhipuUpstreamSuccess(ctx, acc)
	}
	*now = now.Add(65 * time.Minute)
	rl.observeZhipuUpstreamSuccess(ctx, acc)
	require.Equal(t, 3, capOf(acc.ID))

	// 退出高峰（18:05）：回到非高峰 5。
	*now = time.Date(2026, 12, 7, 18, 5, 0, 0, zhipuPeakZone)
	require.Equal(t, 5, capOf(acc.ID))

	// 有 7 天 1313 记录的恢复号（payg-8/9/10 类）：非高峰也锁在 recovery_cap=2，且不能升档。
	store.strikes[17] = 3
	require.Equal(t, 2, capOf(17))
	rl.observeZhipuEnvelopeAcquire(17, "glm-5.3-flash", true, 2, 2)
	*now = now.Add(2 * time.Hour)
	for i := 0; i < 250; i++ {
		rl.observeZhipuUpstreamSuccess(ctx, &Account{ID: 17, Platform: PlatformZhipu})
	}
	require.Equal(t, 2, capOf(17), "account with 7d strikes stays capped at recovery_cap")

	// Redis 计数清零超过 30s 缓存窗口后自动恢复正常上限。
	store.mu.Lock()
	delete(store.strikes, 17)
	store.mu.Unlock()
	*now = now.Add(31 * time.Second)
	require.Equal(t, 4, capOf(17))
}

func TestZhipuAdaptiveEnvelopePersistsAcrossRestart(t *testing.T) {
	store := newZhipuAdaptiveStoreStub()
	rl1, cfg := newTestAdaptiveRateLimit(store)
	ctx := context.Background()
	acc := &Account{ID: 15, Platform: PlatformZhipu}
	fixedZhipuClock(t, zhipuTestEpoch)

	// 实例 1 刹车到 3。
	rl1.observeZhipuRateLimit1302(ctx, acc)
	require.Equal(t, 3, rl1.zhipuEffectiveTotalCap(ctx, acc.ID, cfg.Gateway.Scheduling.ModelConcurrency, cfg.Gateway.Scheduling.ZhipuEnvelope))

	// 重启后实例 2 从 Redis 恢复为 3。
	rl2, _ := newTestAdaptiveRateLimit(store)
	require.Equal(t, 3, rl2.zhipuEffectiveTotalCap(ctx, acc.ID, cfg.Gateway.Scheduling.ModelConcurrency, cfg.Gateway.Scheduling.ZhipuEnvelope))
}

func TestZhipuEnvelopeAwareLoadBalancing(t *testing.T) {
	store := newZhipuAdaptiveStoreStub()
	rl, cfg := newTestAdaptiveRateLimit(store)
	fixedZhipuClock(t, zhipuTestEpoch)
	ctx := context.Background()

	cache := &scopedCapacityCacheStub{
		scoped: map[int64]map[string]int{
			1: {"glm-5.4": 2, "glm-5.3-flash": 0}, // 总在途 2/4 = 50%
			2: {"glm-5.4": 0, "glm-5.3-flash": 1}, // 总在途 1/4 = 25%
			3: {"glm-5.4": 2, "glm-5.3-flash": 2}, // 总在途 4/4 = 100%（已满）
		},
	}
	conc := NewConcurrencyService(cache)
	svc := &OpenAIGatewayService{
		concurrencyService: conc,
		rateLimitService:   rl,
		cfg:                cfg,
	}
	candidates := []*Account{
		{ID: 1, Platform: PlatformZhipu, Concurrency: 5},
		{ID: 2, Platform: PlatformZhipu, Concurrency: 5},
		{ID: 3, Platform: PlatformZhipu, Concurrency: 5},
	}
	orig := map[int64]*AccountLoadInfo{
		1: {AccountID: 1, LoadRate: 0},
		2: {AccountID: 2, LoadRate: 20},
		3: {AccountID: 3, LoadRate: 40},
	}

	adjusted := svc.applyZhipuEnvelopeLoad(ctx, cfg.Gateway.Scheduling, candidates, "glm-5.3-flash", orig)
	require.Equal(t, 50, adjusted[1].LoadRate, "account 1 carries 2 glm-5.4 out of 4 total")
	require.Equal(t, 25, adjusted[2].LoadRate, "account 2 is genuinely the least loaded")
	require.Equal(t, 100, adjusted[3].LoadRate, "account 3 is full across models")
	// 原缓存不被原地修改（避免并发竞态）。
	require.Equal(t, 0, orig[1].LoadRate)
	require.Equal(t, 40, orig[3].LoadRate)
}

func TestGroupCapacityAdaptiveEnvelopeElasticFlash(t *testing.T) {
	store := newZhipuAdaptiveStoreStub()
	store.strikes[3] = 3 // 账号 3 为恢复号，封顶 2
	rl, cfg := newTestAdaptiveRateLimit(store)
	now := fixedZhipuClock(t, zhipuTestEpoch)
	ctx := context.Background()

	// 账号 2 在非高峰爬到 5。
	rl.observeZhipuEnvelopeAcquire(2, "glm-5.3-flash", true, 4, 4)
	*now = now.Add(65 * time.Minute)
	for i := 0; i < 200; i++ {
		rl.observeZhipuUpstreamSuccess(ctx, &Account{ID: 2, Platform: PlatformZhipu})
	}

	accounts := []Account{
		{ID: 1, Platform: PlatformZhipu, Concurrency: 5}, // 健康 4
		{ID: 2, Platform: PlatformZhipu, Concurrency: 5}, // 爬坡 5，当前跑着 2 路 5.4
		{ID: 3, Platform: PlatformZhipu, Concurrency: 3}, // 恢复 2
		{ID: 4, Platform: PlatformZhipu, Concurrency: 3}, // 单路（不计入可用容量）
	}
	rl.markZhipuRestricted(ctx, 4, zhipuRestrictedTTL)

	cache := &scopedCapacityCacheStub{
		scoped: map[int64]map[string]int{
			2: {"glm-5.4": 2},
		},
	}
	svc := ProvideGroupCapacityService(
		&scopedCapacityAccountRepoStub{accounts: accounts},
		nil,
		NewConcurrencyService(cache),
		nil,
		nil,
		cfg,
		rl,
	)

	summary, err := svc.GetGroupCapacityByID(ctx, 9)
	require.NoError(t, err)
	require.Equal(t, 11, summary.ConcurrencyMax, "4 + 5 + 2 (account 4 restricted excluded)")
	require.Equal(t, 2, summary.ConcurrencyUsed)
	require.Equal(t, map[string]int{"glm-5.4": 6, "glm-5.3-flash": 9}, summary.ConcurrencyMaxByModel,
		"5.4 stays stable (2+2+2=6); flash borrows remaining envelope (4 + (5-2) + 2 = 9 <= 11)")
	require.Equal(t, map[string]int{"glm-5.4": 2, "glm-5.3-flash": 0}, summary.ConcurrencyUsedByModel)
	require.Equal(t, []int64{4}, summary.FairUseRestrictedAccounts)
	require.NotNil(t, summary.ZhipuPeak)
	require.False(t, *summary.ZhipuPeak)

	// 切到高峰时段：账号 1/2/3 各 2 路 -> 总计 6；5.4 每号 1 -> 3；Flash = 2 + (2-2) + 2 = 4。
	*now = time.Date(2026, 12, 7, 15, 0, 0, 0, zhipuPeakZone)
	rl.markZhipuRestricted(ctx, 4, zhipuRestrictedTTL)
	summary, err = svc.GetGroupCapacityByID(ctx, 9)
	require.NoError(t, err)
	require.Equal(t, 6, summary.ConcurrencyMax)
	require.Equal(t, map[string]int{"glm-5.4": 3, "glm-5.3-flash": 4}, summary.ConcurrencyMaxByModel)
	require.True(t, *summary.ZhipuPeak)

	// 所有账号均受限时，分桶依然保留为 0（不触发客户端 no-flash-bucket 退化）。
	rl.markZhipuRestricted(ctx, 1, zhipuRestrictedTTL)
	rl.markZhipuRestricted(ctx, 2, zhipuRestrictedTTL)
	rl.markZhipuRestricted(ctx, 3, zhipuRestrictedTTL)
	summary, err = svc.GetGroupCapacityByID(ctx, 9)
	require.NoError(t, err)
	require.Zero(t, summary.ConcurrencyMax)
	require.Equal(t, map[string]int{"glm-5.4": 0, "glm-5.3-flash": 0}, summary.ConcurrencyMaxByModel)
	require.Equal(t, map[string]int{"glm-5.4": 2, "glm-5.3-flash": 0}, summary.ConcurrencyUsedByModel)
}
