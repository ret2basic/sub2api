package service

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// 2026-12-08：GLM 流量全挤在 payg-8/9/10 三个号上，三个号都吃了 1313。冷却只在派发前拦，
// 新会话照样被选到这三个号上（冷却号的请求都在本地被拒，看上去负载最低），当天本地回了
// 4,041 次 429，其余 7 个号闲着。下面钉住：新会话绕开冷却号，已绑定的会话等自己的号，
// 全部冷却时照旧由派发前的闸门回 429。

// heldZhipuRateLimit 构造一个只有本地冷却表的限流服务，ids 里的号还要冷却 5 分钟。
func heldZhipuRateLimit(ids ...int64) *RateLimitService {
	rl := &RateLimitService{zhipuFairUseUntil: map[int64]time.Time{}}
	for _, id := range ids {
		rl.zhipuFairUseUntil[id] = time.Now().Add(5 * time.Minute)
	}
	return rl
}

// zhipuFairUseStoreStub 是 Redis 冷却表的桩：网关重启后本地表是空的，冷却只在 Redis 里。
type zhipuFairUseStoreStub struct {
	TempUnschedCache

	remaining map[int64]time.Duration
	err       error
}

func (s *zhipuFairUseStoreStub) ZhipuFairUseCooldown(_ context.Context, id int64, minimum time.Duration) (time.Duration, error) {
	if minimum != 0 {
		panic("selection and capacity must only read the hold")
	}
	if s.err != nil {
		return 0, s.err
	}
	return s.remaining[id], nil
}

func zhipuAccount(id int64) *Account {
	return &Account{ID: id, Platform: PlatformZhipu, Type: AccountTypeAPIKey}
}

func TestZhipuFairUseNewSessionSkipsHeldAccount(t *testing.T) {
	svc := &OpenAIGatewayService{rateLimitService: heldZhipuRateLimit(1)}
	sel := &fakeSelector{accounts: []*Account{zhipuAccount(1), zhipuAccount(2)}, released: map[int64]int{}}
	callerExcluded := map[int64]struct{}{99: {}}

	got, _, err := svc.avoidZhipuFairUseHolds(context.Background(), callerExcluded, sel.pick)
	require.NoError(t, err)
	require.Equal(t, int64(2), got.Account.ID)
	require.Equal(t, 1, sel.released[1], "slot on the held account must be released")
	require.Zero(t, sel.released[2])
	require.Equal(t, map[int64]struct{}{99: {}}, callerExcluded, "caller exclusions stay untouched")
	last := sel.calls[len(sel.calls)-1]
	require.Contains(t, last, int64(1))
	require.Contains(t, last, int64(99))
}

func TestZhipuFairUseBoundSessionWaitsForItsAccount(t *testing.T) {
	rl := heldZhipuRateLimit(1)
	svc := &OpenAIGatewayService{rateLimitService: rl}
	released := 0
	calls := 0
	held := zhipuAccount(1)
	got, decision, err := svc.avoidZhipuFairUseHolds(context.Background(), nil,
		func(map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
			calls++
			return &AccountSelectionResult{Account: held, Acquired: true, ReleaseFunc: func() { released++ }},
				OpenAIAccountScheduleDecision{StickySessionHit: true}, nil
		})
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Account.ID, "a bound session stays on its own account")
	require.True(t, decision.StickySessionHit)
	require.Equal(t, 1, calls)
	require.Zero(t, released)

	// 派发前的闸门照旧回 429 和剩余冷却时间，不换号。
	block := rl.zhipuFairUseBlock(context.Background(), got.Account)
	require.NotNil(t, block)
	require.Equal(t, http.StatusTooManyRequests, block.StatusCode)
	require.Equal(t, NextAccountStop, block.NextAccountAction)
	require.NotEmpty(t, block.ResponseHeaders.Get("Retry-After"))

	// 传统路径只在选号结果上标粘性命中时同样算已绑定。
	got, _, err = svc.avoidZhipuFairUseHolds(context.Background(), nil,
		func(map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
			return &AccountSelectionResult{Account: held, stickySessionHit: true}, OpenAIAccountScheduleDecision{}, nil
		})
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Account.ID)
}

func TestZhipuFairUseAllHeldFallsBackToDispatchGate(t *testing.T) {
	rl := heldZhipuRateLimit(1, 2)
	svc := &OpenAIGatewayService{rateLimitService: rl}
	sel := &fakeSelector{accounts: []*Account{zhipuAccount(1), zhipuAccount(2)}, released: map[int64]int{}}

	got, _, err := svc.avoidZhipuFairUseHolds(context.Background(), nil, sel.pick)
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Account.ID, "with every account held, selection falls back to the original order")
	require.Len(t, sel.calls, 4)
	require.Empty(t, sel.calls[3], "the fallback pass uses the caller's exclusions only")
	require.Equal(t, 1, sel.released[1])
	require.Equal(t, 1, sel.released[2])
	require.NotNil(t, rl.zhipuFairUseBlock(context.Background(), got.Account), "the dispatch gate answers with the hold")
}

func TestZhipuFairUseReadsHoldFromRedisAfterRestart(t *testing.T) {
	rl := &RateLimitService{tempUnschedCache: &zhipuFairUseStoreStub{remaining: map[int64]time.Duration{1: 4 * time.Minute}}}
	svc := &OpenAIGatewayService{rateLimitService: rl}
	sel := &fakeSelector{accounts: []*Account{zhipuAccount(1), zhipuAccount(2)}, released: map[int64]int{}}

	got, _, err := svc.avoidZhipuFairUseHolds(context.Background(), nil, sel.pick)
	require.NoError(t, err)
	require.Equal(t, int64(2), got.Account.ID)
}

func TestZhipuFairUseLeavesOthersAlone(t *testing.T) {
	ctx := context.Background()

	// 非智谱号即使 ID 撞上冷却表也不受影响。
	svc := &OpenAIGatewayService{rateLimitService: heldZhipuRateLimit(1)}
	grok := &Account{ID: 1, Platform: PlatformGrok}
	sel := &fakeSelector{accounts: []*Account{grok}, released: map[int64]int{}}
	got, _, err := svc.avoidZhipuFairUseHolds(ctx, nil, sel.pick)
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Account.ID)
	require.Len(t, sel.calls, 1)

	// 没注入限流服务时不过滤。
	sel = &fakeSelector{accounts: []*Account{zhipuAccount(1)}, released: map[int64]int{}}
	got, _, err = (&OpenAIGatewayService{}).avoidZhipuFairUseHolds(ctx, nil, sel.pick)
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Account.ID)

	// Redis 读不到时不排除，派发前的闸门会再查一次。
	broken := &RateLimitService{tempUnschedCache: &zhipuFairUseStoreStub{err: errors.New("redis down")}}
	sel = &fakeSelector{accounts: []*Account{zhipuAccount(1), zhipuAccount(2)}, released: map[int64]int{}}
	got, _, err = (&OpenAIGatewayService{rateLimitService: broken}).avoidZhipuFairUseHolds(ctx, nil, sel.pick)
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Account.ID)
	require.Zero(t, sel.released[1])

	// 第一轮的选号错误原样返回。
	boom := errors.New("pricing restriction")
	_, _, err = svc.avoidZhipuFairUseHolds(ctx, nil,
		func(map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
			return nil, OpenAIAccountScheduleDecision{}, boom
		})
	require.ErrorIs(t, err, boom)
}

// 走真实的传统调度路径（负载批量选号）：冷却号负载为 0、另一个号负载 50，修之前新会话会落到冷却号上。
func TestZhipuFairUseLegacySchedulerKeepsNewSessionsOffHeldAccount(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	ctx := context.Background()
	groupID := int64(9)
	accounts := []Account{
		{ID: 17, Platform: PlatformZhipu, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 6, Priority: 0, GroupIDs: []int64{groupID}},
		{ID: 3, Platform: PlatformZhipu, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 6, Priority: 0, GroupIDs: []int64{groupID}},
	}
	cfg := newSchedulerTestOpenAIWSV2Config()
	cfg.Gateway.Scheduling.LoadBatchEnabled = true
	cfg.Gateway.Scheduling.StickySessionMaxWaiting = 50
	svc := &OpenAIGatewayService{
		accountRepo: schedulerTestOpenAIAccountRepo{accounts: accounts},
		cache:       &schedulerTestGatewayCache{},
		cfg:         cfg,
		concurrencyService: NewConcurrencyService(schedulerTestConcurrencyCache{loadMap: map[int64]*AccountLoadInfo{
			17: {AccountID: 17, LoadRate: 0},
			3:  {AccountID: 3, LoadRate: 50},
		}}),
		rateLimitService: heldZhipuRateLimit(17),
	}
	sel := func(sessionHash string) (*AccountSelectionResult, OpenAIAccountScheduleDecision) {
		selection, decision, err := svc.SelectAccountWithSchedulerForCapability(
			ctx, &groupID, "", sessionHash, "glm-5.4", nil,
			OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityChatCompletions, false, false, false, PlatformZhipu,
		)
		require.NoError(t, err)
		require.NotNil(t, selection)
		require.NotNil(t, selection.Account)
		if selection.ReleaseFunc != nil {
			selection.ReleaseFunc()
		}
		return selection, decision
	}

	selection, decision := sel("fresh-session")
	require.Equal(t, int64(3), selection.Account.ID, "a new session must not land on the held account")
	require.False(t, decision.StickySessionHit)
	bound, err := svc.getStickySessionAccountID(ctx, &groupID, "fresh-session")
	require.NoError(t, err)
	require.Equal(t, int64(3), bound, "the new session ends up bound to the open account")

	require.NoError(t, svc.setStickySessionAccountID(ctx, &groupID, "bound-session", 17, time.Hour))
	selection, decision = sel("bound-session")
	require.Equal(t, int64(17), selection.Account.ID, "a bound session waits for its own account")
	require.True(t, decision.StickySessionHit)

	// 没有会话标识的请求每次都按新会话选。
	selection, _ = sel("")
	require.Equal(t, int64(3), selection.Account.ID)
}

func TestGroupCapacityByIDSubtractsFairUseHeldAccounts(t *testing.T) {
	ctx := context.Background()
	cache := newScopedCapacityCache()
	cache.scoped = map[int64]map[string]int{1: {"glm-5.4": 2}}
	repo := &scopedCapacityAccountRepoStub{accounts: []Account{
		{ID: 1, Concurrency: 6, Platform: PlatformZhipu},
		{ID: 2, Concurrency: 6, Platform: PlatformZhipu},
	}}
	newSvc := func(reader zhipuFairUseHoldReader) *GroupCapacityService {
		svc := NewGroupCapacityService(repo, nil, NewConcurrencyService(cache), nil, nil)
		svc.SetModelConcurrency(map[string]int{"glm-5.4": 6, "glm-5.3-flash": 5})
		svc.SetZhipuFairUseHoldReader(reader)
		return svc
	}

	// 1 号冷却：可用容量只算 2 号，在途数照常统计。
	summary, err := newSvc(heldZhipuRateLimit(1)).GetGroupCapacityByID(ctx, 9)
	require.NoError(t, err)
	require.Equal(t, 6, summary.ConcurrencyMax)
	require.Equal(t, map[string]int{"glm-5.4": 6, "glm-5.3-flash": 5}, summary.ConcurrencyMaxByModel)
	require.Equal(t, 1, summary.FairUseHeldAccounts)
	require.Equal(t, 2, summary.ConcurrencyUsedByModel["glm-5.4"])

	// 全部冷却：桶还在，容量写 0。
	summary, err = newSvc(heldZhipuRateLimit(1, 2)).GetGroupCapacityByID(ctx, 9)
	require.NoError(t, err)
	require.Zero(t, summary.ConcurrencyMax)
	require.Equal(t, map[string]int{"glm-5.4": 0, "glm-5.3-flash": 0}, summary.ConcurrencyMaxByModel)
	require.Equal(t, 2, summary.FairUseHeldAccounts)

	// 读不到冷却或没注入时不扣。
	broken := &RateLimitService{tempUnschedCache: &zhipuFairUseStoreStub{err: errors.New("redis down")}}
	for _, reader := range []zhipuFairUseHoldReader{broken, nil} {
		summary, err = newSvc(reader).GetGroupCapacityByID(ctx, 9)
		require.NoError(t, err)
		require.Equal(t, 12, summary.ConcurrencyMax)
		require.Zero(t, summary.FairUseHeldAccounts)
	}

	// 非智谱号不查冷却。
	grokRepo := &scopedCapacityAccountRepoStub{accounts: []Account{{ID: 1, Concurrency: 5, Platform: PlatformGrok}}}
	svc := NewGroupCapacityService(grokRepo, nil, NewConcurrencyService(cache), nil, nil)
	svc.SetZhipuFairUseHoldReader(heldZhipuRateLimit(1))
	summary, err = svc.GetGroupCapacityByID(ctx, 16)
	require.NoError(t, err)
	require.Equal(t, 5, summary.ConcurrencyMax)
	require.Zero(t, summary.FairUseHeldAccounts)
}
