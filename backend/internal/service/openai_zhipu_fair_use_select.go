package service

import (
	"context"
	"log/slog"
	"time"
)

// 新会话绕开 1313 冷却中的智谱号（2026-12-08，fuhrer 分支）。
//
// 智谱回 1313（公平使用限流）后，网关把这个号冷却 5 分钟，上游给了 Retry-After 就按它
// （7e440647f）。冷却只在派发前拦：选中的号还在冷却，就在本地回 429 和剩余时间，不换号，
// 已绑定的会话因此等自己的号，不会跨号。可新会话也照常被选到冷却中的号上，而且冷却号的请求
// 都在本地被拒，看上去负载最低，按负载排序反而最先被选中。12-08 当天本地回了 4,041 次 429、
// 只成功 1,054 次，全落在 payg-8/9/10 三个冷却号上，其余 7 个号闲着。
//
// 做法：会话还没绑定号（选号结果不是粘性命中）时，选中的号如果在冷却，就释放刚占的槽位、
// 排除它再选。已绑定的会话照旧等自己的号。能用的号全在冷却时照旧选号，由派发前的闸门回 429
// 和剩余时间。读冷却出错时不排除，派发前的闸门会再查一次。

// maxZhipuFairUseAvoidPasses 限制一次选号里因为冷却而重选的次数，防止异常时空转。
const maxZhipuFairUseAvoidPasses = 16

// zhipuFairUseHoldFor 返回这个号剩余的 1313 冷却。非智谱号、没注入限流服务、读不到时返回 0。
func (s *OpenAIGatewayService) zhipuFairUseHoldFor(ctx context.Context, account *Account) time.Duration {
	if s == nil || s.rateLimitService == nil || account == nil || !account.IsZhipu() {
		return 0
	}
	wait, err := s.rateLimitService.zhipuFairUseRemaining(ctx, account.ID)
	if err != nil && wait <= 0 {
		slog.Warn("zhipu_fair_use.select_read_failed_open", "account_id", account.ID, "error", err)
	}
	return wait
}

// isStickySelection 判断选中的号是不是会话已经绑定的号。
func isStickySelection(selection *AccountSelectionResult, decision OpenAIAccountScheduleDecision) bool {
	return decision.StickySessionHit || decision.StickyPreviousHit || (selection != nil && selection.stickySessionHit)
}

// avoidZhipuFairUseHolds 是冷却重选循环，selectFn 按给定的排除集选一次号。
// 调用方传进来的排除集（换号失败过的号）不改动，冷却中的号记在副本里。
func (s *OpenAIGatewayService) avoidZhipuFairUseHolds(
	ctx context.Context,
	excludedIDs map[int64]struct{},
	selectFn func(excluded map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error),
) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
	excluded := excludedIDs
	skipped := 0
	var heldIDs map[int64]struct{}
	restrictedSkipped := false
	for {
		selection, decision, err := selectFn(excluded)
		if err != nil || selection == nil || selection.Account == nil {
			if skipped == 0 {
				return selection, decision, err
			}
			// 能用的号全在停用或单路：先找单路的号，全部停用时照旧选号，由派发前的闸门回 429 和剩余停用时间。
			slog.Info("zhipu_fair_use.all_candidates_held", "skipped", skipped)
			return s.zhipuFairUseFallback(excludedIDs, heldIDs, restrictedSkipped, selectFn)
		}
		// 内容哈希派生的会话（客户端没带会话 ID）不算绑定：智谱看不到会话，改选别的号不会让同一会话跨号。
		if isStickySelection(selection, decision) && !zhipuImplicitSession(ctx) {
			return selection, decision, nil
		}
		wait := s.zhipuFairUseHoldFor(ctx, selection.Account)
		restricted := wait <= 0 && s.zhipuRestrictedFor(ctx, selection.Account)
		if wait <= 0 && !restricted {
			return selection, decision, nil
		}
		if selection.ReleaseFunc != nil {
			selection.ReleaseFunc()
		}
		id := selection.Account.ID
		if restricted {
			// 单路的号不接新会话（2026-12-09，zhipu_envelope.go）。
			restrictedSkipped = true
			slog.Info("zhipu_fair_use.skip_restricted_account", "account_id", id, "pass", skipped)
		} else {
			if heldIDs == nil {
				heldIDs = make(map[int64]struct{})
			}
			heldIDs[id] = struct{}{}
			slog.Info("zhipu_fair_use.skip_held_account", "account_id", id, "remaining", wait.Round(time.Second), "pass", skipped)
		}
		if skipped == 0 {
			excluded = cloneExcludedAccountIDs(excludedIDs)
			if excluded == nil {
				excluded = make(map[int64]struct{})
			}
		}
		if _, dup := excluded[id]; dup || skipped+1 >= maxZhipuFairUseAvoidPasses {
			return s.zhipuFairUseFallback(excludedIDs, heldIDs, restrictedSkipped, selectFn)
		}
		excluded[id] = struct{}{}
		skipped++
	}
}

// zhipuFairUseFallback 在能用的号都停用或单路时选号：先排除停用的号，让新会话落到单路的号上排队用那 1 路；
// 全部停用时照旧选号，由派发前的闸门回 429 和剩余停用时间。
func (s *OpenAIGatewayService) zhipuFairUseFallback(
	excludedIDs map[int64]struct{},
	heldIDs map[int64]struct{},
	restrictedSkipped bool,
	selectFn func(excluded map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error),
) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
	if restrictedSkipped && len(heldIDs) > 0 {
		withoutHeld := cloneExcludedAccountIDs(excludedIDs)
		if withoutHeld == nil {
			withoutHeld = make(map[int64]struct{}, len(heldIDs))
		}
		for id := range heldIDs {
			withoutHeld[id] = struct{}{}
		}
		selection, decision, err := selectFn(withoutHeld)
		if err == nil && selection != nil && selection.Account != nil {
			slog.Info("zhipu_fair_use.new_session_on_restricted_account", "account_id", selection.Account.ID)
			return selection, decision, nil
		}
	}
	return selectFn(excludedIDs)
}
