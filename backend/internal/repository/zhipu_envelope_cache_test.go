package repository

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// 智谱号全模型合计上限（2026-12-09）：在某个分桶占槽时，同一账号各分桶加起来的在途数也要小于合计上限。
func TestAcquireAccountSlotEnvelope(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	now := time.Now()
	mr.SetTime(now)
	cache := NewConcurrencyCache(rdb, 15, 0).(*concurrencyCache)
	ctx := context.Background()
	siblingsOf := map[string][]string{
		"glm-5.4":       {"", "glm-5.3-flash"},
		"glm-5.3-flash": {"", "glm-5.4"},
	}
	acquire := func(scope string, scopeCap, totalCap int, id string) bool {
		t.Helper()
		ok, err := cache.AcquireAccountSlotEnvelope(ctx, 7, scope, scopeCap, siblingsOf[scope], totalCap, id)
		require.NoError(t, err)
		return ok
	}

	require.True(t, acquire("glm-5.4", 2, 3, "a"))
	require.True(t, acquire("glm-5.4", 2, 3, "b"))
	require.False(t, acquire("glm-5.4", 2, 3, "c"), "bucket cap")
	require.True(t, acquire("glm-5.3-flash", 1, 3, "d"), "total 2 < 3")
	require.False(t, acquire("glm-5.3-flash", 2, 3, "e"), "total cap even though the flash bucket has room")
	require.True(t, acquire("glm-5.4", 2, 3, "a"), "re-acquiring an existing member refreshes it")

	// 单路（合计 1）：号上还有任何在途请求就不放行。
	require.False(t, acquire("glm-5.4", 2, 1, "f"))
	require.NoError(t, cache.ReleaseAccountSlotScoped(ctx, 7, "glm-5.4", "a"))
	require.NoError(t, cache.ReleaseAccountSlotScoped(ctx, 7, "glm-5.4", "b"))
	require.False(t, acquire("glm-5.4", 2, 1, "f"), "the flash request is still in flight")
	require.NoError(t, cache.ReleaseAccountSlotScoped(ctx, 7, "glm-5.3-flash", "d"))
	require.True(t, acquire("glm-5.4", 2, 1, "f"))
	require.False(t, acquire("glm-5.3-flash", 1, 1, "g"))

	// 账号级桶（不在分桶里的模型）也计入合计。
	require.NoError(t, cache.ReleaseAccountSlotScoped(ctx, 7, "glm-5.4", "f"))
	require.NoError(t, rdb.ZAdd(ctx, accountSlotKey(7), redis.Z{Score: float64(now.Unix()), Member: "legacy"}).Err())
	require.False(t, acquire("glm-5.4", 2, 1, "h"))

	// 过期成员先清掉再计数。
	require.NoError(t, rdb.ZAdd(ctx, accountSlotKey(7), redis.Z{Score: float64(now.Add(-time.Hour).Unix()), Member: "legacy"}).Err())
	require.True(t, acquire("glm-5.4", 2, 1, "h"))

	// 别的账号不受影响。
	ok, err := cache.AcquireAccountSlotEnvelope(ctx, 8, "glm-5.4", 2, siblingsOf["glm-5.4"], 1, "x")
	require.NoError(t, err)
	require.True(t, ok)
}

func TestZhipuRestrictedStore(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	cache := &tempUnschedCache{rdb: rdb}
	ctx := context.Background()

	since, remaining, err := cache.ZhipuRestrictedGet(ctx, 20)
	require.NoError(t, err)
	require.True(t, since.IsZero())
	require.Zero(t, remaining)

	entered := time.Unix(1_765_000_000, 0)
	since, remaining, err = cache.ZhipuRestrictedMark(ctx, 20, entered, 24*time.Hour)
	require.NoError(t, err)
	require.Equal(t, entered, since)
	require.Equal(t, 24*time.Hour, remaining)

	// 再次进入：保留原进入时间，有效期取更长的。
	since, remaining, err = cache.ZhipuRestrictedMark(ctx, 20, entered.Add(time.Hour), time.Hour)
	require.NoError(t, err)
	require.Equal(t, entered, since)
	require.Equal(t, 24*time.Hour, remaining)
	since, remaining, err = cache.ZhipuRestrictedMark(ctx, 20, entered.Add(time.Hour), 30*time.Hour)
	require.NoError(t, err)
	require.Equal(t, entered, since)
	require.Equal(t, 30*time.Hour, remaining)

	since, remaining, err = cache.ZhipuRestrictedGet(ctx, 20)
	require.NoError(t, err)
	require.Equal(t, entered, since)
	require.InDelta(t, (30 * time.Hour).Seconds(), remaining.Seconds(), 1)

	mr.FastForward(31 * time.Hour)
	_, remaining, err = cache.ZhipuRestrictedGet(ctx, 20)
	require.NoError(t, err)
	require.Zero(t, remaining)
}

func TestAcquireAccountSlotEnvelopeObservedAndElasticBorrow(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	mr.SetTime(time.Now())
	cache := NewConcurrencyCache(rdb, 15, 0).(*concurrencyCache)
	ctx := context.Background()
	siblings := map[string][]string{
		"glm-5.4":       {"", "glm-5.3-flash"},
		"glm-5.3-flash": {"", "glm-5.4"},
	}

	// 5.4 闲着时，Flash 可以借满总包络（4 路）。
	for i, id := range []string{"f1", "f2", "f3", "f4"} {
		ok, total, err := cache.AcquireAccountSlotEnvelopeObserved(ctx, 9, "glm-5.3-flash", 5, siblings["glm-5.3-flash"], 4, id)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, i+1, total)
	}
	// 第 5 路被总包络 4 挡住，同时返回当前总在途 4。
	ok, total, err := cache.AcquireAccountSlotEnvelopeObserved(ctx, 9, "glm-5.3-flash", 5, siblings["glm-5.3-flash"], 4, "f5")
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, 4, total)

	// 重入刷新不重复计数。
	ok, total, err = cache.AcquireAccountSlotEnvelopeObserved(ctx, 9, "glm-5.3-flash", 5, siblings["glm-5.3-flash"], 4, "f1")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 4, total)

	// 总包络升到 5 后立刻能放进第 5 路。
	ok, total, err = cache.AcquireAccountSlotEnvelopeObserved(ctx, 9, "glm-5.3-flash", 5, siblings["glm-5.3-flash"], 5, "f5")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 5, total)
}

func TestZhipuStrikesAndEnvelopeStateStore(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	cache := &tempUnschedCache{rdb: rdb}
	ctx := context.Background()

	strikes, err := cache.ZhipuFairUseStrikes(ctx, 17)
	require.NoError(t, err)
	require.Zero(t, strikes)

	_, _, err = cache.ZhipuFairUseStrike(ctx, 17, 0, []time.Duration{time.Hour}, 7*24*time.Hour)
	require.NoError(t, err)
	strikes, err = cache.ZhipuFairUseStrikes(ctx, 17)
	require.NoError(t, err)
	require.Equal(t, int64(1), strikes)

	raw, err := cache.ZhipuEnvelopeStateGet(ctx, 17)
	require.NoError(t, err)
	require.Nil(t, raw)

	payload := []byte(`{"offpeak_cap":3,"peak_cap":2}`)
	require.NoError(t, cache.ZhipuEnvelopeStateSet(ctx, 17, payload, 24*time.Hour))
	got, err := cache.ZhipuEnvelopeStateGet(ctx, 17)
	require.NoError(t, err)
	require.Equal(t, payload, got)

	mr.FastForward(25 * time.Hour)
	got, err = cache.ZhipuEnvelopeStateGet(ctx, 17)
	require.NoError(t, err)
	require.Nil(t, got)
}
