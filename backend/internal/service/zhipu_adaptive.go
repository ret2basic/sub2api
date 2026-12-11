package service

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

// 智谱订阅号的有界 AIMD 自适应总包络控制器（2026-12-11，fuhrer 分支）。
//
// 背景（网关库 2026-12-01～12-11 实测）：
//   - 1302 跟随单号全模型合计在途数（含当前请求）：非高峰 1～4 路几乎零报错（4 路 6,728 次仅 2 次，
//     0.030%），5 路开始小幅抬头（0.119%），6 路出现明显断崖（0.985%，跳涨 8 倍）。
//   - glm-5.3-flash 平均耗时 13.5s（p50 5.2s），glm-5.4 平均耗时 34.5s（p90 89.6s），
//     且 11-20 以来 Flash 的 95,332 次请求里 1313=0、1305=0。
//   - 此前总包络硬编码等于各模型分桶上限之和，为了压住总在途被迫把 Flash 锁在 1 路/号，
//     即使 5.4 完全空闲也借不到槽位。
//
// 设计：
//  1. 总包络与单模型分桶解耦：单号总在途上限 C(account) 独立配置并由 Lua 原子闸兜底，
//     Flash 分桶上限可设至硬顶（如 5），5.4 维持 2（高峰 1），闲时 Flash 借满全号、忙时共享总顶。
//  2. 有界 AIMD 自适应（仅用 1302/1305 调速，绝不用 1313 试探）：
//     - 收到 1302：立即 C = max(min, C-1)（30s 内在途突发去重不连减），并冻结升档 30 分钟；
//     - 收到 1305（上游模型共享过载）：冻结升档 15 分钟；若当前 C 高于初始基线则撤回 1 档，不伤基线；
//     - 触顶满载且连续 60 分钟、≥200 次 2xx 零限流：慢升 C = min(max, C+1)；
//     - 1313 仍走原两段保护（单路 24h → 阶梯停用），且 7 天内 strikes > 0 的恢复号硬顶锁在 recovery_cap（默认 2）。

const (
	defaultZhipuRecoveryCap       = 2
	defaultZhipuBrakeCooldown     = 30 * time.Minute
	defaultZhipuBrakeDebounce     = 30 * time.Second
	defaultZhipuOverloadFreeze    = 15 * time.Minute
	defaultZhipuProbeWindow       = 60 * time.Minute
	defaultZhipuProbeMinSuccesses = 200
	zhipuAdaptiveStateTTL         = 24 * time.Hour
	zhipuStrikesRecheck           = 30 * time.Second
)

const (
	zhipuRegimeUnset   = 0
	zhipuRegimeOffpeak = 1
	zhipuRegimePeak    = 2
)

type resolvedZhipuEnvelope struct {
	enabled           bool
	totalMin          int
	totalInitial      int
	totalMax          int
	peakTotalMin      int
	peakTotalInitial  int
	peakTotalMax      int
	recoveryCap       int
	brakeCooldown     time.Duration
	brakeDebounce     time.Duration
	overloadFreeze    time.Duration
	probeWindow       time.Duration
	probeMinSuccesses int
}

func resolveZhipuEnvelopeConfig(cfg config.ZhipuEnvelopeConfig) resolvedZhipuEnvelope {
	if cfg.TotalInitial <= 0 && cfg.TotalMax <= 0 {
		return resolvedZhipuEnvelope{}
	}
	totalMin := cfg.TotalMin
	if totalMin <= 0 {
		totalMin = 2
	}
	totalMax := cfg.TotalMax
	if totalMax < totalMin {
		if cfg.TotalInitial >= totalMin {
			totalMax = cfg.TotalInitial
		} else {
			totalMax = totalMin
		}
	}
	totalInit := cfg.TotalInitial
	if totalInit <= 0 {
		totalInit = totalMin
	}
	if totalInit < totalMin {
		totalInit = totalMin
	}
	if totalInit > totalMax {
		totalInit = totalMax
	}

	peakMin := cfg.PeakTotalMin
	if peakMin <= 0 {
		peakMin = min(2, totalMin)
		if peakMin < 1 {
			peakMin = 1
		}
	}
	peakMax := cfg.PeakTotalMax
	if peakMax < peakMin {
		if cfg.PeakTotalInitial >= peakMin {
			peakMax = cfg.PeakTotalInitial
		} else {
			peakMax = peakMin
		}
	}
	peakInit := cfg.PeakTotalInitial
	if peakInit <= 0 {
		peakInit = peakMin
	}
	if peakInit < peakMin {
		peakInit = peakMin
	}
	if peakInit > peakMax {
		peakInit = peakMax
	}

	recoveryCap := cfg.RecoveryCap
	if recoveryCap <= 0 {
		recoveryCap = defaultZhipuRecoveryCap
	}
	brakeCooldown := time.Duration(cfg.BrakeCooldownMinutes) * time.Minute
	if brakeCooldown <= 0 {
		brakeCooldown = defaultZhipuBrakeCooldown
	}
	brakeDebounce := time.Duration(cfg.BrakeDebounceSeconds) * time.Second
	if brakeDebounce <= 0 {
		brakeDebounce = defaultZhipuBrakeDebounce
	}
	overloadFreeze := time.Duration(cfg.OverloadFreezeMinutes) * time.Minute
	if overloadFreeze <= 0 {
		overloadFreeze = defaultZhipuOverloadFreeze
	}
	probeWindow := time.Duration(cfg.ProbeWindowMinutes) * time.Minute
	if probeWindow <= 0 {
		probeWindow = defaultZhipuProbeWindow
	}
	probeMinSuccesses := cfg.ProbeMinSuccesses
	if probeMinSuccesses <= 0 {
		probeMinSuccesses = defaultZhipuProbeMinSuccesses
	}

	return resolvedZhipuEnvelope{
		enabled:           true,
		totalMin:          totalMin,
		totalInitial:      totalInit,
		totalMax:          totalMax,
		peakTotalMin:      peakMin,
		peakTotalInitial:  peakInit,
		peakTotalMax:      peakMax,
		recoveryCap:       recoveryCap,
		brakeCooldown:     brakeCooldown,
		brakeDebounce:     brakeDebounce,
		overloadFreeze:    overloadFreeze,
		probeWindow:       probeWindow,
		probeMinSuccesses: probeMinSuccesses,
	}
}

func (r resolvedZhipuEnvelope) bounds(peak bool) (mode, minCap, initCap, maxCap int) {
	if peak {
		return zhipuRegimePeak, r.peakTotalMin, r.peakTotalInitial, r.peakTotalMax
	}
	return zhipuRegimeOffpeak, r.totalMin, r.totalInitial, r.totalMax
}

func (r resolvedZhipuEnvelope) clampRecord(rec *zhipuAdaptiveRecord) {
	if rec.OffpeakCap <= 0 {
		rec.OffpeakCap = r.totalInitial
	}
	if rec.OffpeakCap < r.totalMin {
		rec.OffpeakCap = r.totalMin
	}
	if rec.OffpeakCap > r.totalMax {
		rec.OffpeakCap = r.totalMax
	}
	if rec.PeakCap <= 0 {
		rec.PeakCap = r.peakTotalInitial
	}
	if rec.PeakCap < r.peakTotalMin {
		rec.PeakCap = r.peakTotalMin
	}
	if rec.PeakCap > r.peakTotalMax {
		rec.PeakCap = r.peakTotalMax
	}
}

// zhipuAdaptiveRecord 序列化存入 Redis zhipu_envelope:cap:<id>（TTL 24h），
// 供重启续用和 fuhrer-glm-health 只读观测。
type zhipuAdaptiveRecord struct {
	OffpeakCap    int   `json:"offpeak_cap"`
	PeakCap       int   `json:"peak_cap"`
	CooldownUntil int64 `json:"cooldown_until,omitempty"`
	LastBrakeAt   int64 `json:"last_brake_at,omitempty"`
	UpdatedAt     int64 `json:"updated_at,omitempty"`
}

type zhipuAdaptiveEntry struct {
	rec             zhipuAdaptiveRecord
	loaded          bool
	windowMode      int
	windowStartedAt time.Time
	windowSuccesses int
	windowSaturated bool
}

type zhipuStrikesCacheEntry struct {
	strikes   int64
	checkedAt time.Time
}

type zhipuFairUseStrikesReader interface {
	ZhipuFairUseStrikes(ctx context.Context, accountID int64) (int64, error)
}

type zhipuEnvelopeStateStore interface {
	ZhipuEnvelopeStateGet(ctx context.Context, accountID int64) ([]byte, error)
	ZhipuEnvelopeStateSet(ctx context.Context, accountID int64, payload []byte, ttl time.Duration) error
}

func (s *RateLimitService) zhipuEnvelopeCfg(override config.ZhipuEnvelopeConfig) resolvedZhipuEnvelope {
	if resolved := resolveZhipuEnvelopeConfig(override); resolved.enabled {
		return resolved
	}
	if s != nil && s.cfg != nil {
		return resolveZhipuEnvelopeConfig(s.cfg.Gateway.Scheduling.ZhipuEnvelope)
	}
	return resolvedZhipuEnvelope{}
}

// zhipuFairUseStrikesCount 返回该号 7 天内的 1313 停用次数（30s 本地缓存，Redis 优先）。
func (s *RateLimitService) zhipuFairUseStrikesCount(ctx context.Context, accountID int64) int64 {
	if s == nil {
		return 0
	}
	now := zhipuClock()
	s.zhipuFairUseMu.Lock()
	cachedEntry, cached := s.zhipuStrikesCache[accountID]
	localCount := s.countRecentLocalStrikesLocked(accountID, now)
	s.zhipuFairUseMu.Unlock()

	if cached && now.Sub(cachedEntry.checkedAt) < zhipuStrikesRecheck {
		return cachedEntry.strikes
	}

	reader, ok := s.tempUnschedCache.(zhipuFairUseStrikesReader)
	if !ok {
		return localCount
	}
	strikes, err := reader.ZhipuFairUseStrikes(ctx, accountID)
	if err != nil {
		slog.Warn("zhipu_strikes.read_failed", "account_id", accountID, "error", err)
		if cached {
			return cachedEntry.strikes
		}
		return localCount
	}
	s.zhipuFairUseMu.Lock()
	if s.zhipuStrikesCache == nil {
		s.zhipuStrikesCache = make(map[int64]zhipuStrikesCacheEntry)
	}
	s.zhipuStrikesCache[accountID] = zhipuStrikesCacheEntry{
		strikes:   strikes,
		checkedAt: now,
	}
	s.zhipuFairUseMu.Unlock()
	return strikes
}

func (s *RateLimitService) countRecentLocalStrikesLocked(accountID int64, now time.Time) int64 {
	var count int64
	for _, at := range s.zhipuFairUseStrikes[accountID] {
		if now.Sub(at) < zhipuFairUseStrikeWindow {
			count++
		}
	}
	return count
}

func (s *RateLimitService) cacheZhipuFairUseStrikes(accountID int64, strikes int64) {
	if s == nil || strikes <= 0 {
		return
	}
	now := zhipuClock()
	s.zhipuFairUseMu.Lock()
	if s.zhipuStrikesCache == nil {
		s.zhipuStrikesCache = make(map[int64]zhipuStrikesCacheEntry)
	}
	s.zhipuStrikesCache[accountID] = zhipuStrikesCacheEntry{
		strikes:   strikes,
		checkedAt: now,
	}
	s.zhipuFairUseMu.Unlock()
}

// ensureZhipuAdaptiveLoaded 懒加载单号自适应状态：首次访问读一次 Redis，之后纯内存读。
// 注意不在持锁期间访问 Redis。
func (s *RateLimitService) ensureZhipuAdaptiveLoaded(ctx context.Context, accountID int64, resolved resolvedZhipuEnvelope) {
	s.zhipuFairUseMu.Lock()
	entry, exists := s.zhipuAdaptive[accountID]
	if exists && entry.loaded {
		s.zhipuFairUseMu.Unlock()
		return
	}
	s.zhipuFairUseMu.Unlock()

	var loadedRec zhipuAdaptiveRecord
	var hasRedis bool
	if store, ok := s.tempUnschedCache.(zhipuEnvelopeStateStore); ok {
		raw, err := store.ZhipuEnvelopeStateGet(ctx, accountID)
		if err != nil {
			slog.Warn("zhipu_envelope.state_read_failed", "account_id", accountID, "error", err)
		} else if len(raw) > 0 {
			if uerr := json.Unmarshal(raw, &loadedRec); uerr == nil {
				hasRedis = true
			} else {
				slog.Warn("zhipu_envelope.state_decode_failed", "account_id", accountID, "error", uerr)
			}
		}
	}

	s.zhipuFairUseMu.Lock()
	defer s.zhipuFairUseMu.Unlock()
	if s.zhipuAdaptive == nil {
		s.zhipuAdaptive = make(map[int64]*zhipuAdaptiveEntry)
	}
	cur := s.zhipuAdaptive[accountID]
	if cur != nil && cur.loaded {
		return
	}
	if cur == nil {
		cur = &zhipuAdaptiveEntry{}
		s.zhipuAdaptive[accountID] = cur
	}
	if hasRedis {
		cur.rec = loadedRec
	}
	resolved.clampRecord(&cur.rec)
	cur.loaded = true
}

func (s *RateLimitService) getOrInitZhipuAdaptiveLocked(accountID int64, resolved resolvedZhipuEnvelope) *zhipuAdaptiveEntry {
	if s.zhipuAdaptive == nil {
		s.zhipuAdaptive = make(map[int64]*zhipuAdaptiveEntry)
	}
	entry := s.zhipuAdaptive[accountID]
	if entry == nil {
		entry = &zhipuAdaptiveEntry{}
		s.zhipuAdaptive[accountID] = entry
	}
	resolved.clampRecord(&entry.rec)
	return entry
}

func (s *RateLimitService) persistZhipuAdaptiveRecord(accountID int64, rec zhipuAdaptiveRecord) {
	store, ok := s.tempUnschedCache.(zhipuEnvelopeStateStore)
	if !ok {
		return
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return
	}
	persistCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := store.ZhipuEnvelopeStateSet(persistCtx, accountID, payload, zhipuAdaptiveStateTTL); err != nil {
		slog.Warn("zhipu_envelope.state_persist_failed", "account_id", accountID, "error", err)
	}
}

// zhipuEffectiveTotalCap 返回这个智谱号此刻生效的全模型合计在途上限。
// 优先级：单路(1) > 7天有1313记录的恢复封顶(recovery_cap) > 当前时段自适应上限 C(account)。
// 未启用 zhipu_envelope 时退回旧规则（各智谱分桶之和，高峰每桶减 1）。
func (s *RateLimitService) zhipuEffectiveTotalCap(
	ctx context.Context,
	accountID int64,
	modelConcurrency map[string]int,
	override config.ZhipuEnvelopeConfig,
) int {
	peak := zhipuPeakAt(zhipuClock())
	if s != nil {
		if restricted, _ := s.zhipuRestrictedState(ctx, accountID); restricted {
			return 1
		}
	}
	resolved := s.zhipuEnvelopeCfg(override)
	if !resolved.enabled {
		return zhipuAccountTotalCap(modelConcurrency, peak)
	}
	var capVal int
	if s == nil {
		_, _, initCap, _ := resolved.bounds(peak)
		return initCap
	}
	s.ensureZhipuAdaptiveLoaded(ctx, accountID, resolved)
	s.zhipuFairUseMu.Lock()
	entry := s.getOrInitZhipuAdaptiveLocked(accountID, resolved)
	if peak {
		capVal = entry.rec.PeakCap
	} else {
		capVal = entry.rec.OffpeakCap
	}
	s.zhipuFairUseMu.Unlock()

	if strikes := s.zhipuFairUseStrikesCount(ctx, accountID); strikes > 0 && capVal > resolved.recoveryCap {
		capVal = resolved.recoveryCap
	}
	return capVal
}

// observeZhipuEnvelopeAcquire 在带合计上限的分桶占槽后记录是否触顶满载。
// 只有真正打满过当前上限的账号，才有资格在连续无错后尝试升档。
func (s *RateLimitService) observeZhipuEnvelopeAcquire(accountID int64, scope string, _ bool, totalInFlight int, totalCap int) {
	if s == nil || totalCap <= 0 || totalInFlight < totalCap || !isZhipuModelScope(scope) {
		return
	}
	resolved := s.zhipuEnvelopeCfg(config.ZhipuEnvelopeConfig{})
	if !resolved.enabled {
		return
	}
	now := zhipuClock()
	mode, _, _, maxCap := resolved.bounds(zhipuPeakAt(now))

	s.zhipuFairUseMu.Lock()
	defer s.zhipuFairUseMu.Unlock()
	entry := s.getOrInitZhipuAdaptiveLocked(accountID, resolved)
	curCap := entry.rec.OffpeakCap
	if mode == zhipuRegimePeak {
		curCap = entry.rec.PeakCap
	}
	if curCap >= maxCap || now.Unix() < entry.rec.CooldownUntil {
		return
	}
	if entry.windowMode != mode {
		entry.windowMode = mode
		entry.windowStartedAt = now
		entry.windowSuccesses = 0
		entry.windowSaturated = false
	}
	if entry.windowStartedAt.IsZero() {
		entry.windowStartedAt = now
	}
	entry.windowSaturated = true
}

// observeZhipuUpstreamSuccess 在智谱推理请求返回 2xx 时推进无错观察窗，达标后慢升 1 档。
func (s *RateLimitService) observeZhipuUpstreamSuccess(ctx context.Context, account *Account) {
	if s == nil || account == nil || !account.IsZhipu() {
		return
	}
	resolved := s.zhipuEnvelopeCfg(config.ZhipuEnvelopeConfig{})
	if !resolved.enabled {
		return
	}
	if restricted, _ := s.zhipuRestrictedState(ctx, account.ID); restricted {
		return
	}
	if strikes := s.zhipuFairUseStrikesCount(ctx, account.ID); strikes > 0 {
		return
	}
	s.ensureZhipuAdaptiveLoaded(ctx, account.ID, resolved)

	now := zhipuClock()
	peak := zhipuPeakAt(now)
	mode, _, _, maxCap := resolved.bounds(peak)

	var (
		steppedUp    bool
		oldCap       int
		newCap       int
		successes    int
		windowDur    time.Duration
		persistRec   zhipuAdaptiveRecord
		regimeLabel  = "offpeak"
	)
	if peak {
		regimeLabel = "peak"
	}

	s.zhipuFairUseMu.Lock()
	entry := s.getOrInitZhipuAdaptiveLocked(account.ID, resolved)
	if entry.windowMode != mode {
		entry.windowMode = mode
		entry.windowStartedAt = now
		entry.windowSuccesses = 0
		entry.windowSaturated = false
	}
	if now.Unix() < entry.rec.CooldownUntil {
		entry.windowStartedAt = time.Time{}
		entry.windowSuccesses = 0
		entry.windowSaturated = false
		s.zhipuFairUseMu.Unlock()
		return
	}
	if entry.windowStartedAt.IsZero() {
		entry.windowStartedAt = now
	}
	entry.windowSuccesses++

	curCap := entry.rec.OffpeakCap
	if peak {
		curCap = entry.rec.PeakCap
	}
	if curCap < maxCap && entry.windowSaturated &&
		now.Sub(entry.windowStartedAt) >= resolved.probeWindow &&
		entry.windowSuccesses >= resolved.probeMinSuccesses {
		oldCap = curCap
		newCap = curCap + 1
		if peak {
			entry.rec.PeakCap = newCap
		} else {
			entry.rec.OffpeakCap = newCap
		}
		entry.rec.UpdatedAt = now.Unix()
		successes = entry.windowSuccesses
		windowDur = now.Sub(entry.windowStartedAt).Round(time.Second)
		entry.windowStartedAt = now
		entry.windowSuccesses = 0
		entry.windowSaturated = false
		persistRec = entry.rec
		steppedUp = true
	}
	s.zhipuFairUseMu.Unlock()

	if steppedUp {
		s.persistZhipuAdaptiveRecord(account.ID, persistRec)
		slog.Info("zhipu_envelope_step_up",
			"account_id", account.ID,
			"regime", regimeLabel,
			"old_cap", oldCap,
			"new_cap", newCap,
			"window_successes", successes,
			"window_duration", windowDur,
		)
	}
}

// observeZhipuRateLimit1302 收到单号 1302 时立即刹车 -1（含 30s 在途突发去重），并冻结升档 30 分钟。
func (s *RateLimitService) observeZhipuRateLimit1302(ctx context.Context, account *Account) {
	if s == nil || account == nil || !account.IsZhipu() {
		return
	}
	resolved := s.zhipuEnvelopeCfg(config.ZhipuEnvelopeConfig{})
	if !resolved.enabled {
		return
	}
	s.ensureZhipuAdaptiveLoaded(ctx, account.ID, resolved)

	now := zhipuClock()
	peak := zhipuPeakAt(now)
	_, minCap, _, _ := resolved.bounds(peak)
	regimeLabel := "offpeak"
	if peak {
		regimeLabel = "peak"
	}

	var (
		debounced  bool
		oldCap     int
		newCap     int
		persistRec zhipuAdaptiveRecord
	)
	s.zhipuFairUseMu.Lock()
	entry := s.getOrInitZhipuAdaptiveLocked(account.ID, resolved)
	cooldownUntil := now.Add(resolved.brakeCooldown).Unix()
	if cooldownUntil > entry.rec.CooldownUntil {
		entry.rec.CooldownUntil = cooldownUntil
	}
	entry.windowStartedAt = time.Time{}
	entry.windowSuccesses = 0
	entry.windowSaturated = false

	curCap := entry.rec.OffpeakCap
	if peak {
		curCap = entry.rec.PeakCap
	}
	oldCap = curCap
	if entry.rec.LastBrakeAt > 0 && now.Unix()-entry.rec.LastBrakeAt < int64(resolved.brakeDebounce.Seconds()) {
		debounced = true
		newCap = curCap
	} else {
		newCap = curCap - 1
		if newCap < minCap {
			newCap = minCap
		}
		if peak {
			entry.rec.PeakCap = newCap
		} else {
			entry.rec.OffpeakCap = newCap
		}
		entry.rec.LastBrakeAt = now.Unix()
	}
	entry.rec.UpdatedAt = now.Unix()
	persistRec = entry.rec
	s.zhipuFairUseMu.Unlock()

	s.persistZhipuAdaptiveRecord(account.ID, persistRec)
	if debounced {
		slog.Info("zhipu_envelope_brake_debounced",
			"account_id", account.ID,
			"regime", regimeLabel,
			"cap", newCap,
			"cooldown_until", time.Unix(persistRec.CooldownUntil, 0).UTC().Format(time.RFC3339),
		)
	} else {
		slog.Warn("zhipu_envelope_brake_1302",
			"account_id", account.ID,
			"regime", regimeLabel,
			"old_cap", oldCap,
			"new_cap", newCap,
			"cooldown_until", time.Unix(persistRec.CooldownUntil, 0).UTC().Format(time.RFC3339),
		)
	}
}

// isZhipuOverload1305 识别智谱共享模型过载（HTTP 529 或 429，错误码 1305 或文案「访问量过大」）。
func isZhipuOverload1305(account *Account, statusCode int, body []byte) bool {
	if account == nil || !account.IsZhipu() {
		return false
	}
	if statusCode != 529 && statusCode != http.StatusTooManyRequests {
		return false
	}
	return jsonErrorCodeIs(body, "1305") || strings.Contains(string(body), "访问量过大")
}

// observeZhipuOverload1305 收到 1305 过载时冻结升档；若当前高于初始基线则撤回 1 档，不伤基线并发。
func (s *RateLimitService) observeZhipuOverload1305(ctx context.Context, account *Account) {
	if s == nil || account == nil || !account.IsZhipu() {
		return
	}
	resolved := s.zhipuEnvelopeCfg(config.ZhipuEnvelopeConfig{})
	if !resolved.enabled {
		return
	}
	s.ensureZhipuAdaptiveLoaded(ctx, account.ID, resolved)

	now := zhipuClock()
	peak := zhipuPeakAt(now)
	_, _, initCap, _ := resolved.bounds(peak)
	regimeLabel := "offpeak"
	if peak {
		regimeLabel = "peak"
	}

	var (
		pulledBack bool
		oldCap     int
		newCap     int
		persistRec zhipuAdaptiveRecord
	)
	s.zhipuFairUseMu.Lock()
	entry := s.getOrInitZhipuAdaptiveLocked(account.ID, resolved)
	freezeUntil := now.Add(resolved.overloadFreeze).Unix()
	if freezeUntil > entry.rec.CooldownUntil {
		entry.rec.CooldownUntil = freezeUntil
	}
	entry.windowStartedAt = time.Time{}
	entry.windowSuccesses = 0
	entry.windowSaturated = false

	curCap := entry.rec.OffpeakCap
	if peak {
		curCap = entry.rec.PeakCap
	}
	oldCap = curCap
	newCap = curCap
	if curCap > initCap && (entry.rec.LastBrakeAt == 0 || now.Unix()-entry.rec.LastBrakeAt >= int64(resolved.brakeDebounce.Seconds())) {
		newCap = curCap - 1
		if peak {
			entry.rec.PeakCap = newCap
		} else {
			entry.rec.OffpeakCap = newCap
		}
		entry.rec.LastBrakeAt = now.Unix()
		pulledBack = true
	}
	entry.rec.UpdatedAt = now.Unix()
	persistRec = entry.rec
	s.zhipuFairUseMu.Unlock()

	s.persistZhipuAdaptiveRecord(account.ID, persistRec)
	if pulledBack {
		slog.Warn("zhipu_envelope_overload_pullback",
			"account_id", account.ID,
			"regime", regimeLabel,
			"old_cap", oldCap,
			"new_cap", newCap,
			"cooldown_until", time.Unix(persistRec.CooldownUntil, 0).UTC().Format(time.RFC3339),
		)
	} else {
		slog.Info("zhipu_envelope_overload_freeze",
			"account_id", account.ID,
			"regime", regimeLabel,
			"cap", newCap,
			"cooldown_until", time.Unix(persistRec.CooldownUntil, 0).UTC().Format(time.RFC3339),
		)
	}
}

// observeZhipuFairUse1313 收到 1313 时把自适应状态也收敛到恢复上限，避免退出单路后立刻打满。
func (s *RateLimitService) observeZhipuFairUse1313(ctx context.Context, account *Account) {
	if s == nil || account == nil || !account.IsZhipu() {
		return
	}
	resolved := s.zhipuEnvelopeCfg(config.ZhipuEnvelopeConfig{})
	if !resolved.enabled {
		return
	}
	s.ensureZhipuAdaptiveLoaded(ctx, account.ID, resolved)

	now := zhipuClock()
	var persistRec zhipuAdaptiveRecord
	s.zhipuFairUseMu.Lock()
	entry := s.getOrInitZhipuAdaptiveLocked(account.ID, resolved)
	if entry.rec.OffpeakCap > resolved.recoveryCap {
		entry.rec.OffpeakCap = resolved.recoveryCap
	}
	if entry.rec.PeakCap > resolved.recoveryCap {
		entry.rec.PeakCap = resolved.recoveryCap
	}
	resolved.clampRecord(&entry.rec)
	if cooldownUntil := now.Add(resolved.brakeCooldown).Unix(); cooldownUntil > entry.rec.CooldownUntil {
		entry.rec.CooldownUntil = cooldownUntil
	}
	entry.rec.LastBrakeAt = now.Unix()
	entry.rec.UpdatedAt = now.Unix()
	entry.windowStartedAt = time.Time{}
	entry.windowSuccesses = 0
	entry.windowSaturated = false
	persistRec = entry.rec
	s.zhipuFairUseMu.Unlock()

	s.persistZhipuAdaptiveRecord(account.ID, persistRec)
}

func isZhipuCountTokensPath(req *http.Request) bool {
	return req != nil && req.URL != nil && strings.Contains(req.URL.Path, "count_tokens")
}

// applyZhipuEnvelopeLoad 把智谱号的全模型合计在途负载并入 loadMap（返回新 map，绝不原地修改共享缓存）。
// 这样 Flash 选号时会按总在途负载率（含 5.4 在途）挑最空的号，避免往 5.4 已满的号上叠加 Flash，
// 同时也按动态上限 C(account) 比例摊平健康号与恢复号之间的流量。
func (s *OpenAIGatewayService) applyZhipuEnvelopeLoad(
	ctx context.Context,
	cfg config.GatewaySchedulingConfig,
	candidates []*Account,
	requestSlotScope string,
	loadMap map[int64]*AccountLoadInfo,
) map[int64]*AccountLoadInfo {
	if s == nil || s.concurrencyService == nil || requestSlotScope == "" || !isZhipuModelScope(requestSlotScope) || len(candidates) == 0 {
		return loadMap
	}
	scopes := zhipuModelScopes(cfg.ModelConcurrency)
	if len(scopes) == 0 {
		return loadMap
	}
	zhipuIDs := make([]int64, 0, len(candidates))
	zhipuAccounts := make(map[int64]*Account, len(candidates))
	for _, acc := range candidates {
		if acc != nil && acc.IsZhipu() {
			zhipuIDs = append(zhipuIDs, acc.ID)
			zhipuAccounts[acc.ID] = acc
		}
	}
	if len(zhipuIDs) == 0 {
		return loadMap
	}

	scopedUsage := s.concurrencyService.GetAccountScopedConcurrencyBatch(ctx, zhipuIDs, scopes)
	baseUsage, _ := s.concurrencyService.GetAccountConcurrencyBatch(ctx, zhipuIDs)

	cloned := make(map[int64]*AccountLoadInfo, len(loadMap)+len(zhipuIDs))
	for id, info := range loadMap {
		if info != nil {
			cp := *info
			cloned[id] = &cp
		}
	}
	for id, acc := range zhipuAccounts {
		totalUsed := baseUsage[id]
		for _, n := range scopedUsage[id] {
			totalUsed += n
		}
		totalCap := s.rateLimitService.zhipuEffectiveTotalCap(ctx, id, cfg.ModelConcurrency, cfg.ZhipuEnvelope)
		if acc.Concurrency > 0 && totalCap > acc.Concurrency {
			totalCap = acc.Concurrency
		}
		envelopeRate := 100
		if totalCap > 0 {
			envelopeRate = (totalUsed * 100) / totalCap
		}
		info := cloned[id]
		if info == nil {
			info = &AccountLoadInfo{AccountID: id}
			cloned[id] = info
		}
		if envelopeRate > info.LoadRate {
			info.LoadRate = envelopeRate
		}
	}
	return cloned
}
