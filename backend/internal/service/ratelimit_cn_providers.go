package service

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/tidwall/gjson"
)

// 国产供应商（kimi/zhipu/deepseek）的响应式冷却辅助。
//
// 与 openai/anthropic 不同：
//   - 余额不足是「可恢复」状态（充值/检测恢复后自动重新调度），不能走 handleAuthError
//     永久置 status=error。这里改为 SetTempUnschedulable，由 CN 余额检测周期任务
//     （cn_provider_balance_check_service.go）在余额恢复后 ClearTempUnschedulable。
//   - Coding Plan 滚动窗口耗尽（429）的冷却终点应是真实的窗口重置时间（已由
//     CNProviderQuotaService 落入 account.Extra 快照），而非默认的秒级兜底。

// cnBalanceExtraSuffixLow 标记账号响应过「余额不足」，供余额检测任务区分
// 「确属余额不足」与「尚未探测」。
const cnBalanceExtraSuffixLow = "balance_low"

// cnBalanceLowReasonPrefix 是余额不足临时停调 reason 的稳定前缀。
// 周期余额检测任务据此识别「是我们停调的」并在余额恢复后安全清除——不会误清
// 其他子系统（阈值/限流/401）写入的临时停调。
const cnBalanceLowReasonPrefix = "cn_balance_low"

const kimiConcurrentRequestLimitMessage = "You've reached your concurrent request limit. Please wait for your ongoing requests to finish and try again."

const cnConcurrencyLimitReasonPrefix = "cn_concurrency_limit"

func isCNProviderConcurrencyLimit403(account *Account, upstreamMsg string) bool {
	return account != nil && account.Platform == PlatformKimi &&
		strings.TrimSpace(upstreamMsg) == kimiConcurrentRequestLimitMessage
}

// cnQuotaExhausted403ErrorType 是 Kimi Coding Plan 配额窗口耗尽的 403 错误类型。
// 与并发限制 403（见 isCNProviderConcurrencyLimit403）不同，这是 5h/weekly
// 窗口耗尽的限流信号：窗口到期后自动恢复，绝不能落入通用 403 升级计数
// （连续 3 次永久 SetError），必须按 429 口径冷却到真实窗口重置点。
const cnQuotaExhausted403ErrorType = "access_terminated_error"

// cnQuotaExhaustedReasonPrefix 是配额耗尽 403 临时停调 reason 的稳定前缀。
const cnQuotaExhaustedReasonPrefix = "cn_quota_exhausted"

// isCNProviderQuotaExhausted403 识别 CN 供应商配额窗口耗尽的 403。
// 先做廉价的文案子串匹配（usage limit / quota will reset），未命中再解析
// 响应体匹配结构化错误类型（Kimi 的 access_terminated_error），以兼容同族
// 供应商的文案变体。与并发限制文案互斥，两类信号不会误判。
// 仅限 Coding Plan 账号：滚动窗口快照（含重置时间）只有 Coding Plan 账号才有，
// 非 Coding Plan 账号的同类 403 语义不明（可能是需要升级套餐的硬上限），
// 应回退到通用 403 升级逻辑而非无限临时冷却。
func isCNProviderQuotaExhausted403(account *Account, responseBody []byte, upstreamMsg string) bool {
	if account == nil || !account.IsCNProvider() || !account.IsCodingPlan() {
		return false
	}
	msg := strings.ToLower(strings.TrimSpace(upstreamMsg))
	if strings.Contains(msg, "usage limit") || strings.Contains(msg, "quota will reset") {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(gjson.GetBytes(responseBody, "error.type").String()), cnQuotaExhausted403ErrorType)
}

// handleCNProviderQuotaExhausted403 把 CN 供应商配额窗口耗尽的 403 按 429
// 同口径处理：有配额快照时冷却到最早的未来窗口重置点（SetRateLimited，
// 窗口过期后调度自动恢复）；快照缺失（额度探测尚未刷新）时兜底默认 403
// 冷却时长的临时停调，避免过度停调到数天后的窗口。无论哪条路径都不写
// 账号 error 状态。
func (s *RateLimitService) handleCNProviderQuotaExhausted403(
	ctx context.Context,
	account *Account,
	upstreamMsg string,
) {
	if s.cooldownCNProviderToQuotaSnapshotReset(ctx, account, cnQuotaExhaustedReasonPrefix, "cn_quota_exhausted_rate_limited") != nil {
		return
	}

	// upstreamMsg 由调用方（HandleUpstreamError）从同一响应体提取，此处直接复用；
	// 为空时仅存前缀，保证 reason 稳定可检索。
	reason := cnQuotaExhaustedReasonPrefix
	if msg := strings.TrimSpace(upstreamMsg); msg != "" {
		reason += ": " + msg
	}
	until := time.Now().Add(time.Duration(openAI403CooldownMinutesDefault) * time.Minute)
	s.setCNProviderTempUnschedulable(ctx, account, until, cnQuotaExhaustedReasonPrefix, reason, "cn_quota_exhausted_temp_unschedulable")
}

// zhipuTransientRateLimitCooldown 识别智谱 1113 并给出临时停调时长；1302 见 zhipuRateLimitBackoff。
// 不套用 5h/weekly 窗口重置点（2026-09-15 GLM 池 3 天冷却事故）。返回 0 表示未命中。
//
// 1113 原先按「并发数量超过上限」停调 10 分钟。网关库里 11-22 以来的 1113 原文全是
// 「余额不足或无可用资源包,请充值」：号上没有有效套餐（payg-1/2/3 11-22 断档，payg-5 12-05 起），
// 续费前不会自己好。停调 10 分钟意味着每 10 分钟再往没套餐的号上发一次请求，2026-12-09 起
// 这类原文停调 6 小时；续费后在管理台清掉临时停调即可立刻放回。其他原文的 1113 仍按 10 分钟。
const (
	zhipuNoPlanCooldown           = 6 * time.Hour
	zhipuTransientConcurrencyHold = 10 * time.Minute
)

func zhipuTransientRateLimitCooldown(responseBody []byte) time.Duration {
	if len(responseBody) == 0 {
		return 0
	}
	if jsonErrorCodeIs(responseBody, "1113") {
		if zhipuNoPlanMessage(responseBody) {
			return zhipuNoPlanCooldown
		}
		return zhipuTransientConcurrencyHold
	}
	// 1302 不在这里停调：见 zhipuRateLimitBackoff（2026-11-28）。
	return 0
}

// zhipuNoPlanMessage 判断 1113 的原文是不是「余额不足或无可用资源包」（号上没有有效套餐）。
func zhipuNoPlanMessage(responseBody []byte) bool {
	msg := string(responseBody)
	return strings.Contains(msg, "余额不足") || strings.Contains(msg, "无可用资源包") ||
		strings.Contains(msg, "资源包") && strings.Contains(msg, "充值")
}

// zhipuRateLimitBackoff 判断智谱 1302（这个号请求频率超限）要不要只让客户端退避、不动账号状态。
// 2026-11-28 智谱风控后改：原先停调 2 分钟，停调期间这个号上的会话会被挪到别的号，
// 同一个会话的请求出现在多个号上，正是智谱判定共享、聚合转发的特征。现在号照常可调度，
// 网关回 429 加 Retry-After，客户端过一会儿回到同一个号；快照显示窗口用量已接近耗尽时
// 不走这里，仍按窗口冷却（1302 有时是额度用尽的另一种说法）。
func zhipuRateLimitBackoff(account *Account, responseBody []byte) bool {
	return account != nil && account.Platform == PlatformZhipu &&
		jsonErrorCodeIs(responseBody, "1302") &&
		!cnProviderQuotaSnapshotNearExhausted(account, cnFrequencyLimitQuotaGuardPercent)
}

// zhipuModelEntitlementError 识别智谱「模型不在订阅套餐内」错误（错误码 1311，
// 文案「当前订阅套餐暂未开放 <model> 权限」）。模型权限与账号的 5h/weekly 配额、
// 吞吐限流都无关：任何账号级冷却都是误判。
// 2026-09-19 事故：model=glm-5.3-flashX（不存在的模型名）的请求被上游每条都拒
// 1311，网关把它当窗口耗尽冷却账号，再叠加账号故障转移，一条请求把整池 10 个号
// 全部冷却到各自 5h 窗口重置点，GLM 池整体不可用。
// ZhipuModelEntitlementError 对外暴露 1311 判定：网关层用它把「模型不在套餐内」
// 与真正的限流/配额错误区分开——failover 循环对它立即耗尽（换号不可能改变订阅
// 套餐），客户端响应透传真实原因（403 model_not_entitled），不再伪装成
// "Upstream rate limit exceeded"。
func ZhipuModelEntitlementError(responseBody []byte) bool {
	return zhipuModelEntitlementError(responseBody)
}

func zhipuModelEntitlementError(responseBody []byte) bool {
	if len(responseBody) == 0 {
		return false
	}
	if jsonErrorCodeIs(responseBody, "1311") {
		return true
	}
	// 错误码形态变化时的兜底：上游该错误的固定话术同时含「暂未开放」与「权限」。
	msg := string(responseBody)
	return strings.Contains(msg, "暂未开放") && strings.Contains(msg, "权限")
}

// jsonErrorCodeIs 判断 JSON 错误体里 error.code 是否等于指定字符串码。
// 兼容 "code":"1113" / "code": "1113" / "code":1113 三种形态。
func jsonErrorCodeIs(body []byte, code string) bool {
	return bytes.Contains(body, []byte(`"code":"`+code+`"`)) ||
		bytes.Contains(body, []byte(`"code": "`+code+`"`)) ||
		bytes.Contains(body, []byte(`"code":`+code))
}

// handleZhipuTransientRateLimit 对智谱瞬时限流做分钟级临时停调（SetTempUnschedulable，
// 与 kimi 并发 403 同口径），到期自动回到调度，不写 rate_limit_reset_at。
func (s *RateLimitService) handleZhipuTransientRateLimit(
	ctx context.Context,
	account *Account,
	cooldown time.Duration,
	responseBody []byte,
) {
	until := time.Now().Add(cooldown)
	reason := cnConcurrencyLimitReasonPrefix + ": zhipu transient 429 " + truncateForLog(responseBody, 256)
	s.notifyAccountSchedulingBlocked(account, until, cnConcurrencyLimitReasonPrefix)
	if err := s.accountRepo.SetTempUnschedulable(ctx, account.ID, until, reason); err != nil {
		slog.Warn("zhipu_transient_rate_limit_set_failed", "account_id", account.ID, "error", err)
		return
	}
	slog.Info("zhipu_transient_rate_limited",
		"account_id", account.ID,
		"platform", account.Platform,
		"cooldown", cooldown.String(),
		"until", until.UTC(),
	)
}

func (s *RateLimitService) handleCNProviderConcurrencyLimit403(
	ctx context.Context,
	account *Account,
) {
	s.apply429FallbackRateLimit(ctx, account, cnConcurrencyLimitReasonPrefix)
}

// cnBalanceLowReason 构造余额不足临时停调的 reason（带稳定前缀）。
func cnBalanceLowReason(upstreamMsg string) string {
	if upstreamMsg = strings.TrimSpace(upstreamMsg); upstreamMsg != "" {
		return cnBalanceLowReasonPrefix + ": " + upstreamMsg
	}
	return cnBalanceLowReasonPrefix + ": 余额不足，账号临时停调"
}

// cnProviderResponseIndicatesInsufficientBalance 通过响应体文案识别余额不足
// （智谱 payg 无独立余额端点，仅能靠响应文案识别）。
func cnProviderResponseIndicatesInsufficientBalance(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	s := strings.ToLower(string(body))
	return strings.Contains(s, "余额不足") ||
		strings.Contains(s, "insufficient balance") ||
		strings.Contains(s, "insufficient_credit") ||
		strings.Contains(s, "balance is not enough") ||
		strings.Contains(s, "no enough balance")
}

// cnFrequencyLimitQuotaGuardPercent 是「频率型 429」降级前必须通过的额度护栏：
// 快照里任一窗口用量达到该百分比，就不再按频控处理，仍冷却到窗口重置点。
// 快照最多滞后一个额度探测周期（默认 10 分钟），因此真实耗尽在极端情况下可能
// 被短暂降级成秒级冷却；5 秒后重试仍会拿到 429，下一轮探测刷新快照后自动纠正。
const cnFrequencyLimitQuotaGuardPercent = 90

// cnFrequencyLimitMarkers 是「请求频率/速率限制」类 429 的文案特征（小写比较）。
// 智谱实测文案：「您的账户已达到速率限制，请您控制请求频率」。
// 智谱平台过载（错误码 1305）的实测文案「该模型当前访问量过大，请您稍后再试」
// 与账号额度无关，同样按秒级冷却处理。
var cnFrequencyLimitMarkers = []string{
	"速率限制",
	"请求频率",
	"访问频率",
	"请求过于频繁",
	"请求太频繁",
	"too many requests",
	"rate limit exceeded",
	"rate_limit_exceeded",
	"ratelimit exceeded",
	"访问量过大",
}

// cnQuotaExhaustionMarkers 是额度耗尽类文案；命中任一即认为 429 与额度有关，
// 绝不降级为短冷却（宁可多停调，也不要把真耗尽当成限频反复重试）。
var cnQuotaExhaustionMarkers = []string{
	"额度",
	"已用尽",
	"用完",
	"quota",
	"usage limit",
	"insufficient",
	"balance",
}

// cnProviderResponseIndicatesFrequencyLimit 通过响应体文案识别「请求频率/速率
// 限制」类 429 —— 它与滚动窗口的额度消耗无关，重试即可能成功，不该按额度
// 耗尽冷却到窗口结束。命中频控文案且不含任何额度类文案才算频控。
func cnProviderResponseIndicatesFrequencyLimit(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	s := strings.ToLower(string(body))
	matched := false
	for _, marker := range cnFrequencyLimitMarkers {
		if strings.Contains(s, marker) {
			matched = true
			break
		}
	}
	if !matched {
		return false
	}
	for _, marker := range cnQuotaExhaustionMarkers {
		if strings.Contains(s, marker) {
			return false
		}
	}
	return true
}

// cnProviderQuotaSnapshotNearExhausted 判断 Coding Plan 账号的滚动窗口用量快照
// 是否已接近耗尽（任一窗口 >= percent）。快照完全缺失（额度探测还没跑过或
// 解析失败）时返回 true：此时无法证明 429 与额度无关，保守沿用窗口冷却。
func cnProviderQuotaSnapshotNearExhausted(account *Account, percent float64) bool {
	if account == nil || len(account.Extra) == 0 {
		return true
	}
	provider := account.Platform
	suffixes := []string{cnExtraSuffix5hUsed, cnExtraSuffixWeeklyUsed}
	if cnQuotaHasMonthlyWindow(provider) {
		suffixes = append(suffixes, cnExtraSuffixMonthlyUsed)
	}
	seen := false
	for _, suffix := range suffixes {
		raw, ok := account.Extra[cnExtraKey(provider, suffix)]
		if !ok {
			continue
		}
		seen = true
		if schedulingPercentValue(raw) >= percent {
			return true
		}
	}
	return !seen
}

// handleCNProviderInsufficientBalance 把余额不足标记为可恢复的临时停调：
// 写入 balance_low 快照 + SetTempUnschedulable 一个余额检测周期，
// 由周期任务在余额恢复后清除。返回前已通知调度阻塞。
func (s *RateLimitService) handleCNProviderInsufficientBalance(
	ctx context.Context,
	account *Account,
	upstreamMsg string,
) {
	msg := cnBalanceLowReason(upstreamMsg)

	if err := s.accountRepo.UpdateExtra(ctx, account.ID, map[string]any{
		cnExtraKey(account.Platform, cnBalanceExtraSuffixLow): true,
	}); err != nil {
		slog.Warn("cn_balance_low_mark_failed", "account_id", account.ID, "error", err)
	}

	until := time.Now().Add(s.cnBalanceCooldownDuration())
	s.notifyAccountSchedulingBlocked(account, until, "cn_insufficient_balance")
	if err := s.accountRepo.SetTempUnschedulable(ctx, account.ID, until, msg); err != nil {
		slog.Warn("cn_balance_set_temp_unschedulable_failed", "account_id", account.ID, "error", err)
		return
	}
	slog.Info("cn_provider_insufficient_balance",
		"account_id", account.ID,
		"platform", account.Platform,
		"until", until.UTC(),
	)
}

// cnBalanceCooldownDuration 返回余额不足临时停调的持续时长（= 2× 余额检测周期，
// 默认 20 分钟）。周期任务会在余额恢复后提前清除，故此处只需保证冷却覆盖到下一次
// 周期检测即可。
func (s *RateLimitService) cnBalanceCooldownDuration() time.Duration {
	if s == nil {
		return cnBalanceCheckCooldown(nil)
	}
	return cnBalanceCheckCooldown(s.cfg)
}

// cnBalanceCheckCooldown 返回余额类冷却时长（= 2× 余额检测周期，默认周期 10 分钟）。
func cnBalanceCheckCooldown(cfg *config.Config) time.Duration {
	minutes := 10
	if cfg != nil {
		if cfgMin := cfg.Gateway.CNProviders.BalanceCheckIntervalMinutes; cfgMin > 0 {
			minutes = cfgMin
		}
	}
	cooldown := time.Duration(minutes) * time.Minute * 2
	if cooldown < time.Minute {
		cooldown = 10 * time.Minute
	}
	return cooldown
}

// cnProviderQuotaSnapshotReset 读取 Coding Plan 账号快照里的冷却终点。
//
// 选择口径（2026-09-18 修正）：先看「已耗尽」的窗口（used_percent ≥ 100）——
// 被烧满的窗口才是上游拒绝服务的原因，其重置点才是账号真正恢复的时间；多个
// 耗尽窗口取最晚的一个（必须等最后一个约束解除）。此前一律取「最早重置点」，
// 在 5h 窗口空着、weekly 烧满时会把账号只冷却到 5h 翻页，账号回到调度再吃一次
// 403，如此循环，面板上表现为「限流中」与「正常」来回跳、标签与实际不符
// （2026-09-18 kimi 池投诉）；同时它也让 403 反复喂给 OpenAI 阶梯。
//
// 没有耗尽窗口时退回原口径：取最早的重置点。429 多由 5h 滚动窗口触发，取较早
// 点可避免把账号冷却到 weekly 重置（可达数天）的过度停调。
//
// 长窗口守卫（2026-09-15 GLM 池事故修正）：weekly/monthly 重置点只有在其
// used_percent ≥ 100（快照证实窗口确实耗尽）时才可采纳。此前 5h 快照恰好过期
// （周期探测失败或窗口刚翻页）时会「无路可走」直接落到 weekly，把瞬时的
// 5h 翻页/探测盲区放大成 3-4 天停调。5h 窗口（最长 5 小时）reset 在未来即信任。
// 无快照或均已过期返回 nil。
func cnProviderQuotaSnapshotReset(account *Account, now time.Time) *time.Time {
	if account == nil || len(account.Extra) == 0 {
		return nil
	}
	switch {
	case account.IsOpenCodeGo():
	case account.IsCommandCode():
		// 有充值积分时上游跳过窗口检查，429 与窗口无关。
		if !commandCodeWindowsBinding(account.Extra) {
			return nil
		}
	case account.IsCNProvider() && account.IsCodingPlan():
	default:
		return nil
	}
	provider := account.Platform
	type cnSnapshotWindow struct {
		resetSuffix string
		usedSuffix  string
		longWindow  bool // weekly/monthly：必须被快照证实耗尽才可采信
	}
	windows := []cnSnapshotWindow{
		{cnExtraSuffix5hReset, cnExtraSuffix5hUsed, false},
		{cnExtraSuffixWeeklyReset, cnExtraSuffixWeeklyUsed, true},
	}
	if cnQuotaHasMonthlyWindow(provider) {
		windows = append(windows, cnSnapshotWindow{cnExtraSuffixMonthlyReset, cnExtraSuffixMonthlyUsed, true})
	}
	var earliest, latestExhausted *time.Time
	for _, w := range windows {
		t := parseSchedulingResetAt(account.Extra[cnExtraKey(provider, w.resetSuffix)])
		if t == nil || !t.After(now) {
			continue
		}
		exhausted := cnProviderWindowUsedAtLeast(account, provider, w.usedSuffix, 100)
		// 长窗口必须被快照证实耗尽（used>=100）才允许作为冷却终点。
		if w.longWindow && !exhausted {
			continue
		}
		if earliest == nil || t.Before(*earliest) {
			earliest = t
		}
		if exhausted && (latestExhausted == nil || t.After(*latestExhausted)) {
			latestExhausted = t
		}
	}
	if latestExhausted != nil {
		return latestExhausted
	}
	return earliest
}

// cooldownCNProviderToQuotaSnapshotReset 把账号冷却到配额快照中最早的未来窗口
// 重置点（SetRateLimited，窗口过期后调度自动恢复），供 429（OpenCodeGo /
// Coding Plan）与配额耗尽 403 共用。仅在冷却成功持久化后返回非 nil；
// 无快照或写库失败时返回 nil，由调用方落入各自的兜底逻辑（避免写库失败
// 时账号完全失去持久冷却）。
func (s *RateLimitService) cooldownCNProviderToQuotaSnapshotReset(ctx context.Context, account *Account, reason, logEvent string) *time.Time {
	until := cnProviderQuotaSnapshotReset(account, time.Now())
	if until == nil {
		return nil
	}
	s.notifyAccountSchedulingBlocked(account, *until, reason)
	if err := s.accountRepo.SetRateLimited(ctx, account.ID, *until); err != nil {
		slog.Warn("rate_limit_set_failed", "account_id", account.ID, "error", err)
		return nil
	}
	slog.Info(logEvent,
		"account_id", account.ID,
		"platform", account.Platform,
		"reset_at", until.UTC(),
	)
	return until
}

// setCNProviderTempUnschedulable 写临时停调（含调度层通知与日志），供 CN 403
// 各分支（并发限制、配额耗尽兜底）共用。告警 key 由 notifyReason 派生，保持
// 各分支既有日志 key 稳定（<prefix>_set_temp_unschedulable_failed）。
func (s *RateLimitService) setCNProviderTempUnschedulable(ctx context.Context, account *Account, until time.Time, notifyReason, storeReason, logEvent string) {
	s.notifyAccountSchedulingBlocked(account, until, notifyReason)
	if err := s.accountRepo.SetTempUnschedulable(ctx, account.ID, until, storeReason); err != nil {
		slog.Warn(notifyReason+"_set_temp_unschedulable_failed", "account_id", account.ID, "error", err)
		return
	}
	slog.Info(logEvent,
		"account_id", account.ID,
		"platform", account.Platform,
		"until", until.UTC(),
	)
}

// cnProviderWindowUsedAtLeast 判断快照中某窗口的 used_percent 是否 ≥ threshold。
// used_percent 由 CNProviderQuotaService 写入（int 百分比）。读取失败/缺失返回 false
// （保守：不确认耗尽就不允许长窗口冷却）。
func cnProviderWindowUsedAtLeast(account *Account, provider string, usedSuffix string, threshold float64) bool {
	raw, ok := account.Extra[cnExtraKey(provider, usedSuffix)]
	if !ok || raw == nil {
		return false
	}
	var used float64
	switch v := raw.(type) {
	case float64:
		used = v
	case int:
		used = float64(v)
	case int64:
		used = float64(v)
	case json.Number:
		parsed, err := v.Float64()
		if err != nil {
			return false
		}
		used = parsed
	case string:
		parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil {
			return false
		}
		used = parsed
	default:
		return false
	}
	return used >= threshold
}

// applyCNProviderReactive429 处理国产供应商的 429 响应。
// 返回 true 表示已处理（调用方应 return），false 表示未命中、继续走默认 429 逻辑。
func (s *RateLimitService) applyCNProviderReactive429(
	ctx context.Context,
	account *Account,
	headers http.Header,
	responseBody []byte,
) bool {
	if account.IsOpenCodeGo() {
		if s.cooldownCNProviderToQuotaSnapshotReset(ctx, account, "429", "opencode_go_rate_limited") != nil {
			return true
		}
		if resetAt := parseOpenAIRateLimitResetTime(responseBody); resetAt != nil {
			resetTime := time.Unix(*resetAt, 0)
			s.notifyAccountSchedulingBlocked(account, resetTime, "429")
			if err := s.accountRepo.SetRateLimited(ctx, account.ID, resetTime); err != nil {
				slog.Warn("rate_limit_set_failed", "account_id", account.ID, "error", err)
				return true
			}
			slog.Info("opencode_go_rate_limited",
				"account_id", account.ID,
				"platform", account.Platform,
				"reset_at", resetTime,
			)
			return true
		}
		return false
	}
	if !account.IsCNProvider() {
		return false
	}
	// 0) 智谱 1302（请求频率超上限）且额度有余：不停调，只让客户端退避（见 zhipuRateLimitBackoff）；
	// 同时触发自适应总包络单号刹车 -1（zhipu_adaptive.go）。
	if zhipuRateLimitBackoff(account, responseBody) {
		s.observeZhipuRateLimit1302(ctx, account)
		slog.Info("zhipu_rate_limit_backoff",
			"account_id", account.ID,
			"handling", "no_cooldown_client_retry_after",
			"upstream_msg", extractUpstreamErrorMessage(responseBody),
		)
		return true
	}
	// 0.1) 智谱瞬时限流（1113 并发超上限）：分钟级临时停调，
	// 绝不套用配额窗口重置点（此类错误与 5h/weekly 窗口无关）。
	if account.Platform == PlatformZhipu {
		if cooldown := zhipuTransientRateLimitCooldown(responseBody); cooldown > 0 {
			s.handleZhipuTransientRateLimit(ctx, account, cooldown, responseBody)
			return true
		}
	}
	// 0.5) 智谱模型无权限（1311「当前订阅套餐暂未开放 X 权限」）：模型不在套餐里，
	// 与账号配额/限流无关，绝不能被下面的窗口冷却分支吞掉（2026-09-19 整池打毒事故）。
	// 返回 true = 已处理：不做任何账号状态变更，上游错误按原样回给客户端。
	if account.Platform == PlatformZhipu && zhipuModelEntitlementError(responseBody) {
		slog.Warn("cn_model_not_entitled",
			"account_id", account.ID,
			"platform", account.Platform,
			"upstream_msg", extractUpstreamErrorMessage(responseBody),
		)
		return true
	}
	// 1) 余额不足文案：可恢复临时停调（含智谱 payg 这类无余额端点的场景）。
	if cnProviderResponseIndicatesInsufficientBalance(responseBody) {
		s.handleCNProviderInsufficientBalance(ctx, account, extractUpstreamErrorMessage(responseBody))
		return true
	}
	// 2) 频率型 429（"速率限制"/"请求频率"）：与滚动窗口额度无关，交给默认 429
	// 兜底使用秒级冷却（管理端可配，默认 5s）。否则一次并发突发会把账号冷却到
	// 5h 窗口结束（实测 1.5~4.8 小时），把「限频」误伤成「额度耗尽」。
	// 护栏：快照显示窗口用量已接近耗尽时不降级，仍按窗口冷却（见
	// cnProviderQuotaSnapshotNearExhausted）。
	if account.IsCodingPlan() &&
		cnProviderResponseIndicatesFrequencyLimit(responseBody) &&
		!cnProviderQuotaSnapshotNearExhausted(account, cnFrequencyLimitQuotaGuardPercent) {
		slog.Info("cn_coding_plan_frequency_429",
			"account_id", account.ID,
			"platform", account.Platform,
			"handling", "short_429_cooldown",
		)
		return false
	}
	// 3) Coding Plan 窗口耗尽：冷却到快照中最早的窗口重置点（见
	// cnProviderQuotaSnapshotReset：429 多由 5h 窗口触发，取较早点避免过度停调）。
	if account.IsCodingPlan() &&
		s.cooldownCNProviderToQuotaSnapshotReset(ctx, account, "429", "cn_coding_plan_rate_limited") != nil {
		return true
	}
	return false
}
