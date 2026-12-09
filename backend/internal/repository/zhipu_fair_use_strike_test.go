package repository

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// 2026-12-09：1313 冷却按 7 天内第几次被判走阶梯（1h、6h、24h），冷却期间陆续回来的 1313 不算新的一次。
func TestZhipuFairUseStrikeLadder(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := &tempUnschedCache{rdb: client}
	ctx := context.Background()
	ladder := []time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour}
	window := 7 * 24 * time.Hour

	hold, strikes, err := store.ZhipuFairUseStrike(ctx, 7, 0, ladder, window)
	require.NoError(t, err)
	require.Equal(t, time.Hour, hold)
	require.EqualValues(t, 1, strikes)

	// 同一次判定陆续回来的 1313：不加计数，冷却不缩短。
	server.FastForward(10 * time.Minute)
	hold, strikes, err = store.ZhipuFairUseStrike(ctx, 7, 0, ladder, window)
	require.NoError(t, err)
	require.Equal(t, 50*time.Minute, hold)
	require.Zero(t, strikes)
	// 上游给的 Retry-After 更长时按上游延长，仍不加计数。
	hold, strikes, err = store.ZhipuFairUseStrike(ctx, 7, 2*time.Hour, ladder, window)
	require.NoError(t, err)
	require.Equal(t, 2*time.Hour, hold)
	require.Zero(t, strikes)
	// 读冷却的老接口看到的是同一个键。
	remaining, err := store.ZhipuFairUseCooldown(ctx, 7, 0)
	require.NoError(t, err)
	require.Equal(t, 2*time.Hour, remaining)

	server.FastForward(2 * time.Hour)
	hold, strikes, err = store.ZhipuFairUseStrike(ctx, 7, 0, ladder, window)
	require.NoError(t, err)
	require.Equal(t, 6*time.Hour, hold)
	require.EqualValues(t, 2, strikes)

	server.FastForward(6 * time.Hour)
	hold, strikes, err = store.ZhipuFairUseStrike(ctx, 7, 0, ladder, window)
	require.NoError(t, err)
	require.Equal(t, 24*time.Hour, hold)
	require.EqualValues(t, 3, strikes)

	server.FastForward(24 * time.Hour)
	hold, strikes, err = store.ZhipuFairUseStrike(ctx, 7, 0, ladder, window)
	require.NoError(t, err)
	require.Equal(t, 24*time.Hour, hold, "after the last step every strike holds for the last step")
	require.EqualValues(t, 4, strikes)

	// 别的号互不影响。
	hold, strikes, err = store.ZhipuFairUseStrike(ctx, 8, 0, ladder, window)
	require.NoError(t, err)
	require.Equal(t, time.Hour, hold)
	require.EqualValues(t, 1, strikes)

	// 7 天没再被判，计数清零，从 1 小时重新开始。
	server.FastForward(window + time.Hour)
	hold, strikes, err = store.ZhipuFairUseStrike(ctx, 7, 0, ladder, window)
	require.NoError(t, err)
	require.Equal(t, time.Hour, hold)
	require.EqualValues(t, 1, strikes)

	// 上游下限比阶梯长时按上游。
	server.FastForward(2 * time.Hour)
	hold, _, err = store.ZhipuFairUseStrike(ctx, 7, 30*time.Hour, ladder, window)
	require.NoError(t, err)
	require.Equal(t, 30*time.Hour, hold)

	_, _, err = store.ZhipuFairUseStrike(ctx, 9, 0, nil, window)
	require.Error(t, err)
}
