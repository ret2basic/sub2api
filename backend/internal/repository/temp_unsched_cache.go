package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

const tempUnschedPrefix = "temp_unsched:account:"

const openAIAPIKeyHealthFailurePrefix = "openai_apikey_health:"

// This hold is checked after selection, independently of scheduler availability.
var extendZhipuFairUseHold = redis.NewScript(`
	local ttl = redis.call('PTTL', KEYS[1])
	local minimum = tonumber(ARGV[1])
	if minimum > ttl then
		redis.call('SET', KEYS[1], '1', 'PX', minimum)
		return minimum
	end
	return ttl
`)

func (c *tempUnschedCache) ZhipuFairUseCooldown(ctx context.Context, accountID int64, minimum time.Duration) (time.Duration, error) {
	key := fmt.Sprintf("zhipu_fair_use:account:%d", accountID)
	if minimum <= 0 {
		ttl, err := c.rdb.PTTL(ctx, key).Result()
		return max(ttl, 0), err
	}
	// Redis accepts whole milliseconds. Round up so another gateway cannot
	// resume a fraction of a millisecond before the upstream deadline.
	millis := 1 + (minimum-1)/time.Millisecond
	ms, err := extendZhipuFairUseHold.Run(ctx, c.rdb, []string{key}, int64(millis)).Int64()
	return time.Duration(ms) * time.Millisecond, err
}

// strikeZhipuFairUse 记一次 1313 判定（KEYS[1] 冷却键，KEYS[2] 7 天计数键；ARGV[1] 上游下限毫秒，
// ARGV[2] 计数有效期毫秒，ARGV[3..] 阶梯毫秒）。号还在冷却：同一次判定陆续回来的 1313，只按上游下限
// 延长、不加计数，返回 {剩余, 当前计数, 0}。否则计数加一、续期，按阶梯和上游下限取大者冷却，
// 返回 {冷却, 计数, 1}。
var strikeZhipuFairUse = redis.NewScript(`
	local floor = tonumber(ARGV[1])
	local ttl = redis.call('PTTL', KEYS[1])
	if ttl > 0 then
		if floor > ttl then
			redis.call('SET', KEYS[1], '1', 'PX', floor)
			ttl = floor
		end
		return {ttl, tonumber(redis.call('GET', KEYS[2]) or '0'), 0}
	end
	local strikes = redis.call('INCR', KEYS[2])
	redis.call('PEXPIRE', KEYS[2], tonumber(ARGV[2]))
	local steps = #ARGV - 2
	local idx = strikes
	if idx > steps then
		idx = steps
	end
	local hold = tonumber(ARGV[2 + idx])
	if floor > hold then
		hold = floor
	end
	redis.call('SET', KEYS[1], '1', 'PX', hold)
	return {hold, strikes, 1}
`)

func (c *tempUnschedCache) ZhipuFairUseStrike(ctx context.Context, accountID int64, floor time.Duration, ladder []time.Duration, window time.Duration) (time.Duration, int64, error) {
	if len(ladder) == 0 {
		return 0, 0, fmt.Errorf("zhipu fair-use ladder is empty")
	}
	keys := []string{
		fmt.Sprintf("zhipu_fair_use:account:%d", accountID),
		fmt.Sprintf("zhipu_fair_use:strikes:%d", accountID),
	}
	// 上游下限向上取整到毫秒，与 ZhipuFairUseCooldown 一致。
	floorMillis := int64(0)
	if floor > 0 {
		floorMillis = int64(1 + (floor-1)/time.Millisecond)
	}
	args := []any{floorMillis, int64(window / time.Millisecond)}
	for _, step := range ladder {
		args = append(args, int64(step/time.Millisecond))
	}
	res, err := strikeZhipuFairUse.Run(ctx, c.rdb, keys, args...).Int64Slice()
	if err != nil {
		return 0, 0, err
	}
	if len(res) < 2 {
		return 0, 0, fmt.Errorf("zhipu fair-use strike: unexpected reply %v", res)
	}
	strikes := res[1]
	if len(res) > 2 && res[2] == 0 {
		// 这次没加计数（号还在冷却），对调用方报 0，日志里不重复记成新判定。
		strikes = 0
	}
	return time.Duration(res[0]) * time.Millisecond, strikes, nil
}

var openAIAPIKeyHealthFailureScript = redis.NewScript(`
	local key = KEYS[1]
	local sequence_key = key .. ':sequence'
	local now = redis.call('TIME')
	local now_ms = (tonumber(now[1]) * 1000) + math.floor(tonumber(now[2]) / 1000)
	local window_ms = tonumber(ARGV[1]) * 60 * 1000
	local threshold = tonumber(ARGV[2])
	local sequence = redis.call('INCR', sequence_key)

	redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ms - window_ms)
	redis.call('ZADD', key, now_ms, tostring(now_ms) .. ':' .. tostring(sequence))
	local count = redis.call('ZCARD', key)
	local ttl = math.max(60, (tonumber(ARGV[1]) + 1) * 60)
	redis.call('EXPIRE', key, ttl)
	redis.call('EXPIRE', sequence_key, ttl)
	if count >= threshold then
		redis.call('DEL', key, sequence_key)
		return {count, 1}
	end
	return {count, 0}
`)

var tempUnschedSetScript = redis.NewScript(`
	local key = KEYS[1]
	local new_until = tonumber(ARGV[1])
	local new_value = ARGV[2]
	local new_ttl = tonumber(ARGV[3])

	local existing = redis.call('GET', key)
	if existing then
		local ok, existing_data = pcall(cjson.decode, existing)
		if ok and existing_data and existing_data.until_unix then
			local existing_until = tonumber(existing_data.until_unix)
			if existing_until and new_until <= existing_until then
				return 0
			end
		end
	end

	redis.call('SET', key, new_value, 'EX', new_ttl)
	return 1
`)

type tempUnschedCache struct {
	rdb *redis.Client
}

func NewTempUnschedCache(rdb *redis.Client) service.TempUnschedCache {
	return &tempUnschedCache{rdb: rdb}
}

// SetTempUnsched 设置临时不可调度状态（只延长不缩短）
func (c *tempUnschedCache) SetTempUnsched(ctx context.Context, accountID int64, state *service.TempUnschedState) error {
	key := fmt.Sprintf("%s%d", tempUnschedPrefix, accountID)

	stateJSON, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}

	ttl := time.Until(time.Unix(state.UntilUnix, 0))
	if ttl <= 0 {
		return nil // 已过期，不设置
	}

	ttlSeconds := int(ttl.Seconds())
	if ttlSeconds < 1 {
		ttlSeconds = 1
	}

	_, err = tempUnschedSetScript.Run(ctx, c.rdb, []string{key}, state.UntilUnix, string(stateJSON), ttlSeconds).Result()
	return err
}

// GetTempUnsched 获取临时不可调度状态
func (c *tempUnschedCache) GetTempUnsched(ctx context.Context, accountID int64) (*service.TempUnschedState, error) {
	key := fmt.Sprintf("%s%d", tempUnschedPrefix, accountID)

	val, err := c.rdb.Get(ctx, key).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var state service.TempUnschedState
	if err := json.Unmarshal([]byte(val), &state); err != nil {
		return nil, fmt.Errorf("unmarshal state: %w", err)
	}

	return &state, nil
}

// DeleteTempUnsched 删除临时不可调度状态
func (c *tempUnschedCache) DeleteTempUnsched(ctx context.Context, accountID int64) error {
	key := fmt.Sprintf("%s%d", tempUnschedPrefix, accountID)
	return c.rdb.Del(ctx, key).Err()
}

func (c *tempUnschedCache) openAIAPIKeyHealthKey(accountID int64) string {
	// The hash tag keeps the rolling window and sequence key in one Redis
	// Cluster slot even though the Lua script derives the latter dynamically.
	return fmt.Sprintf("%s{%d}:failures", openAIAPIKeyHealthFailurePrefix, accountID)
}

func (c *tempUnschedCache) RecordOpenAIAPIKeyHealthFailure(ctx context.Context, accountID int64, windowMinutes, threshold int) (int64, bool, error) {
	if windowMinutes < 1 {
		windowMinutes = 1
	}
	if threshold < 1 {
		threshold = 1
	}
	result, err := openAIAPIKeyHealthFailureScript.Run(ctx, c.rdb, []string{c.openAIAPIKeyHealthKey(accountID)}, windowMinutes, threshold).Slice()
	if err != nil {
		return 0, false, fmt.Errorf("record OpenAI API key health failure: %w", err)
	}
	if len(result) != 2 {
		return 0, false, fmt.Errorf("record OpenAI API key health failure: unexpected result length %d", len(result))
	}
	count, countOK := result[0].(int64)
	tripped, trippedOK := result[1].(int64)
	if !countOK || !trippedOK {
		return 0, false, fmt.Errorf("record OpenAI API key health failure: unexpected result types %T/%T", result[0], result[1])
	}
	return count, tripped == 1, nil
}

// 智谱号单路状态（2026-12-09，见 service/zhipu_envelope.go）：键里存进入单路的 Unix 秒，TTL 是剩余有效期。
func zhipuRestrictedKey(accountID int64) string {
	return fmt.Sprintf("zhipu_fair_use:restricted:%d", accountID)
}

// markZhipuRestricted 进入或延长单路：已有记录时保留原进入时间，有效期取更长的一个。
// KEYS[1] 单路键；ARGV[1] 进入时间（Unix 秒），ARGV[2] 有效期毫秒。返回 {进入时间, 有效期毫秒}。
var markZhipuRestricted = redis.NewScript(`
	local since = redis.call('GET', KEYS[1])
	local ttl = tonumber(ARGV[2])
	if since then
		local current = redis.call('PTTL', KEYS[1])
		if current > ttl then
			ttl = current
		end
	else
		since = ARGV[1]
	end
	redis.call('SET', KEYS[1], since, 'PX', ttl)
	return {tonumber(since), ttl}
`)

func (c *tempUnschedCache) ZhipuRestrictedGet(ctx context.Context, accountID int64) (time.Time, time.Duration, error) {
	key := zhipuRestrictedKey(accountID)
	pipe := c.rdb.Pipeline()
	getCmd := pipe.Get(ctx, key)
	ttlCmd := pipe.PTTL(ctx, key)
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return time.Time{}, 0, err
	}
	raw, err := getCmd.Int64()
	if err == redis.Nil {
		return time.Time{}, 0, nil
	}
	if err != nil {
		return time.Time{}, 0, err
	}
	remaining := ttlCmd.Val()
	if remaining <= 0 {
		// 没有过期时间的键（手工写入）按 24 小时算，免得永远单路。
		remaining = 24 * time.Hour
	}
	return time.Unix(raw, 0), remaining, nil
}

func (c *tempUnschedCache) ZhipuRestrictedMark(ctx context.Context, accountID int64, since time.Time, ttl time.Duration) (time.Time, time.Duration, error) {
	millis := ttl.Milliseconds()
	if millis < 1 {
		millis = 1
	}
	res, err := markZhipuRestricted.Run(ctx, c.rdb, []string{zhipuRestrictedKey(accountID)}, since.Unix(), millis).Int64Slice()
	if err != nil {
		return time.Time{}, 0, err
	}
	if len(res) < 2 {
		return time.Time{}, 0, fmt.Errorf("zhipu restricted mark: unexpected reply %v", res)
	}
	return time.Unix(res[0], 0), time.Duration(res[1]) * time.Millisecond, nil
}

// ZhipuFairUseStrikes 读取智谱号 7 天内的 1313 停用计数（键不存在时返回 0）。
func (c *tempUnschedCache) ZhipuFairUseStrikes(ctx context.Context, accountID int64) (int64, error) {
	val, err := c.rdb.Get(ctx, fmt.Sprintf("zhipu_fair_use:strikes:%d", accountID)).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return val, nil
}

// zhipuEnvelopeCapKey 保存智谱号自适应包络状态（JSON，TTL 24h，见 service/zhipu_adaptive.go）。
func zhipuEnvelopeCapKey(accountID int64) string {
	return fmt.Sprintf("zhipu_envelope:cap:%d", accountID)
}

func (c *tempUnschedCache) ZhipuEnvelopeStateGet(ctx context.Context, accountID int64) ([]byte, error) {
	val, err := c.rdb.Get(ctx, zhipuEnvelopeCapKey(accountID)).Bytes()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return val, nil
}

func (c *tempUnschedCache) ZhipuEnvelopeStateSet(ctx context.Context, accountID int64, payload []byte, ttl time.Duration) error {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	return c.rdb.Set(ctx, zhipuEnvelopeCapKey(accountID), payload, ttl).Err()
}
