package service

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// expireZhipuFairUse 让本地表里的冷却立刻到期，模拟时间过去。
func expireZhipuFairUse(rl *RateLimitService, id int64) {
	rl.zhipuFairUseMu.Lock()
	rl.zhipuFairUseUntil[id] = time.Now().Add(-time.Second)
	rl.zhipuFairUseMu.Unlock()
}

func TestZhipuFairUseLocalLadderWithoutRedis(t *testing.T) {
	rl := &RateLimitService{}
	ctx := context.Background()
	near := func(want, got time.Duration) {
		t.Helper()
		require.InDelta(t, want.Seconds(), got.Seconds(), 2)
	}

	hold, strikes, err := rl.zhipuFairUseStrike(ctx, 1, 0)
	require.NoError(t, err)
	near(time.Hour, hold)
	require.EqualValues(t, 1, strikes)

	// 冷却期间陆续回来的 1313 不加计数。
	hold, strikes, err = rl.zhipuFairUseStrike(ctx, 1, 0)
	require.NoError(t, err)
	near(time.Hour, hold)
	require.Zero(t, strikes)

	expireZhipuFairUse(rl, 1)
	hold, strikes, _ = rl.zhipuFairUseStrike(ctx, 1, 0)
	near(6*time.Hour, hold)
	require.EqualValues(t, 2, strikes)

	expireZhipuFairUse(rl, 1)
	hold, strikes, _ = rl.zhipuFairUseStrike(ctx, 1, 0)
	near(24*time.Hour, hold)
	require.EqualValues(t, 3, strikes)

	expireZhipuFairUse(rl, 1)
	hold, _, _ = rl.zhipuFairUseStrike(ctx, 1, 0)
	near(24*time.Hour, hold)

	// 7 天前的判定不算数。
	rl.zhipuFairUseMu.Lock()
	rl.zhipuFairUseStrikes[2] = []time.Time{time.Now().Add(-8 * 24 * time.Hour), time.Now().Add(-8 * 24 * time.Hour)}
	rl.zhipuFairUseMu.Unlock()
	hold, strikes, _ = rl.zhipuFairUseStrike(ctx, 2, 0)
	near(time.Hour, hold)
	require.EqualValues(t, 1, strikes)

	// 上游 Retry-After 更长就按上游。
	hold, _, _ = rl.zhipuFairUseStrike(ctx, 3, 3*time.Hour)
	near(3*time.Hour, hold)

	// 派发前的闸门回的是阶梯冷却的剩余时间。
	block := rl.zhipuFairUseBlock(ctx, &Account{ID: 1, Platform: PlatformZhipu})
	require.NotNil(t, block)
	require.Equal(t, http.StatusTooManyRequests, block.StatusCode)
	require.Equal(t, "86400", block.ResponseHeaders.Get("Retry-After"))
}

// zhipuFairUseStrikeStub 是 Redis 阶梯的桩。
type zhipuFairUseStrikeStub struct {
	TempUnschedCache

	hold    time.Duration
	strikes int64
	err     error
	floors  []time.Duration
}

func (s *zhipuFairUseStrikeStub) ZhipuFairUseCooldown(context.Context, int64, time.Duration) (time.Duration, error) {
	return s.hold, s.err
}

func (s *zhipuFairUseStrikeStub) ZhipuFairUseStrike(_ context.Context, _ int64, floor time.Duration, ladder []time.Duration, window time.Duration) (time.Duration, int64, error) {
	s.floors = append(s.floors, floor)
	if len(ladder) != 3 || window != 7*24*time.Hour {
		panic("unexpected ladder")
	}
	return s.hold, s.strikes, s.err
}

func TestZhipuFairUseStrikePrefersRedisAfterRestart(t *testing.T) {
	ctx := context.Background()
	// 网关重启后本地表是空的；Redis 里这个号还要冷却 20 小时，这次 1313 不是新的判定。
	stub := &zhipuFairUseStrikeStub{hold: 20 * time.Hour}
	rl := &RateLimitService{tempUnschedCache: stub}
	hold, strikes, err := rl.zhipuFairUseStrike(ctx, 5, 0)
	require.NoError(t, err)
	require.Equal(t, 20*time.Hour, hold)
	require.Zero(t, strikes, "Redis decides whether this is a new strike")
	remaining, _ := rl.zhipuFairUseRemaining(ctx, 5)
	require.InDelta(t, (20 * time.Hour).Seconds(), remaining.Seconds(), 2, "the local table adopts the longer shared hold")

	// Redis 出错时按本地阶梯冷却，并把错误报出去。
	broken := &RateLimitService{tempUnschedCache: &zhipuFairUseStrikeStub{err: errors.New("redis down")}}
	hold, strikes, err = broken.zhipuFairUseStrike(ctx, 5, 0)
	require.Error(t, err)
	require.InDelta(t, time.Hour.Seconds(), hold.Seconds(), 2)
	require.EqualValues(t, 1, strikes)

	// 上游 Retry-After 作为下限传给 Redis。
	headers := http.Header{"Retry-After": {"7200"}}
	stub2 := &zhipuFairUseStrikeStub{hold: 2 * time.Hour, strikes: 1}
	(&RateLimitService{tempUnschedCache: stub2}).holdZhipuFairUse(ctx, &Account{ID: 6, Platform: PlatformZhipu}, headers)
	require.Len(t, stub2.floors, 1)
	require.InDelta(t, (2 * time.Hour).Seconds(), stub2.floors[0].Seconds(), 2)
}

// 内容哈希派生的会话（客户端没带会话 ID，如 contract 的 httpx 直调）不占会话名额。
func TestZhipuImplicitSessionSkipsSessionCap(t *testing.T) {
	cache := newZhipuSessionCacheStub()
	svc := &OpenAIGatewayService{}
	svc.SetSessionLimitCache(cache)
	full := zhipuCapAccount(1, 1)
	ctx := context.Background()
	require.True(t, svc.admitZhipuSession(ctx, full, "claude-session"))
	require.False(t, svc.admitZhipuSession(ctx, full, "another-claude-session"), "explicit sessions still respect the cap")

	implicit := WithZhipuImplicitSession(ctx)
	require.True(t, svc.admitZhipuSession(implicit, full, "content-hash-1"))
	require.True(t, svc.admitZhipuSession(implicit, full, "content-hash-2"))
	require.Len(t, cache.sessions[1], 1, "implicit requests are not registered")
	require.False(t, zhipuImplicitSession(ctx))
	require.True(t, zhipuImplicitSession(implicit))
}

// 内容哈希碰巧绑在 1313 冷却中的号上时，照新会话处理，改选别的号。
func TestZhipuImplicitSessionLeavesHeldStickyAccount(t *testing.T) {
	svc := &OpenAIGatewayService{rateLimitService: heldZhipuRateLimit(1)}
	held, free := zhipuAccount(1), zhipuAccount(2)
	released := map[int64]int{}
	pick := func(excluded map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
		if _, skip := excluded[1]; !skip {
			return &AccountSelectionResult{Account: held, Acquired: true, ReleaseFunc: func() { released[1]++ }},
				OpenAIAccountScheduleDecision{StickySessionHit: true}, nil
		}
		return &AccountSelectionResult{Account: free, Acquired: true}, OpenAIAccountScheduleDecision{}, nil
	}

	got, _, err := svc.avoidZhipuFairUseHolds(WithZhipuImplicitSession(context.Background()), nil, pick)
	require.NoError(t, err)
	require.Equal(t, int64(2), got.Account.ID)
	require.Equal(t, 1, released[1])

	// 带会话 ID 的会话照旧等自己的号。
	got, _, err = svc.avoidZhipuFairUseHolds(context.Background(), nil, pick)
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Account.ID)
}

func TestZhipuSessionCapWaitsForAFreeSlot(t *testing.T) {
	svc := &OpenAIGatewayService{}
	ctx := context.Background()
	account := zhipuAccount(3)

	calls := 0
	got, _, err := svc.waitZhipuSessionSlot(ctx, time.Second, 5*time.Millisecond,
		func() (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
			calls++
			if calls < 3 {
				return nil, OpenAIAccountScheduleDecision{}, errZhipuSessionCapReached
			}
			return &AccountSelectionResult{Account: account}, OpenAIAccountScheduleDecision{}, nil
		})
	require.NoError(t, err)
	require.Equal(t, int64(3), got.Account.ID)
	require.Equal(t, 3, calls)

	// 等满以后如实回会话名额已满。
	calls = 0
	_, _, err = svc.waitZhipuSessionSlot(ctx, 30*time.Millisecond, 10*time.Millisecond,
		func() (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
			calls++
			return nil, OpenAIAccountScheduleDecision{}, errZhipuSessionCapReached
		})
	require.ErrorIs(t, err, errZhipuSessionCapReached)
	require.ErrorIs(t, err, ErrNoAvailableAccounts)
	require.GreaterOrEqual(t, calls, 2)
	require.LessOrEqual(t, calls, 4)

	// 别的错误不等。
	calls = 0
	boom := errors.New("boom")
	_, _, err = svc.waitZhipuSessionSlot(ctx, time.Second, time.Millisecond,
		func() (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
			calls++
			return nil, OpenAIAccountScheduleDecision{}, boom
		})
	require.ErrorIs(t, err, boom)
	require.Equal(t, 1, calls)

	// 客户端断开就停。
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	calls = 0
	start := time.Now()
	_, _, err = svc.waitZhipuSessionSlot(cancelled, time.Minute, 20*time.Millisecond,
		func() (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
			calls++
			return nil, OpenAIAccountScheduleDecision{}, errZhipuSessionCapReached
		})
	require.ErrorIs(t, err, errZhipuSessionCapReached)
	require.Equal(t, 1, calls)
	require.Less(t, time.Since(start), time.Second)
}
