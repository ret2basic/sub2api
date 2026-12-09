package middleware

import (
	"log/slog"
	"net/http"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// ZhipuClientRejectReason 写在拒绝响应的 X-Sub2api-Reject-Reason 头里，各工具据此认出这是配置错误。
const ZhipuClientRejectReason = "zhipu-unsupported-client"

// ZhipuClientRejectMessage 是拒绝响应的 message 开头，各工具也可以按它识别。
const ZhipuClientRejectMessage = "sub2api: GLM subscription accepts only supported coding tools (Claude Code, ZCode); send GLM requests through Claude Code"

// ZhipuClientGate 只放行支持的编码工具发往智谱分组的推理请求（2026-12-09）。
//
// 智谱订阅条款（docs.z.ai 的 subscription-terms、usage-policy）只允许在官方支持的工具里使用订阅，
// Claude Code、ZCode 在清单上；SDK 接入和从自己的应用、脚本直接调模型 API 不在授权范围内。近 30 天
// GLM 池的请求里有 65,765 次来自 python-httpx，另有 node、curl、urllib 和不带 User-Agent 的脚本；
// 12-08 payg-9/10 再次被判 1313 时，号上只有这类直调。
//
// 只看 POST（推理请求）；pool-capacity、模型列表等 GET 不受影响。前缀区分大小写。allowedPrefixes 为空时不检查。
// 这里只做准入，不改写请求头：被拒的客户端要改成真的经 Claude Code 发请求。
func ZhipuClientGate(allowedPrefixes []string) gin.HandlerFunc {
	return WithZhipuClientGate(allowedPrefixes, func(c *gin.Context) { c.Next() })
}

// WithZhipuClientGate 先做客户端检查，放行后再交给 next。路由里把它和 groupModelAllowlist 合成一个中间件，
// 各条中间件链的写法保持不变（routes 包的测试按源码文本钉住了链的顺序）。
func WithZhipuClientGate(allowedPrefixes []string, next gin.HandlerFunc) gin.HandlerFunc {
	var prefixes []string
	for _, prefix := range allowedPrefixes {
		if prefix = strings.TrimSpace(prefix); prefix != "" {
			prefixes = append(prefixes, prefix)
		}
	}
	if len(prefixes) == 0 {
		return next
	}
	return func(c *gin.Context) {
		if zhipuClientAllowed(c, prefixes) {
			next(c)
		}
	}
}

// zhipuClientAllowed 放行时返回 true；拒绝时写好 403 响应、中止请求并返回 false。
func zhipuClientAllowed(c *gin.Context, prefixes []string) bool {
	if c.Request.Method != http.MethodPost {
		return true
	}
	apiKey, ok := GetAPIKeyFromContext(c)
	if !ok || apiKey == nil || apiKey.Group == nil || apiKey.Group.Platform != service.PlatformZhipu {
		return true
	}
	userAgent := c.GetHeader("User-Agent")
	for _, prefix := range prefixes {
		if strings.HasPrefix(userAgent, prefix) {
			return true
		}
	}
	logged := userAgent
	if len(logged) > 120 {
		logged = logged[:120]
	}
	slog.Warn("zhipu_unsupported_client_rejected", "api_key_id", apiKey.ID, "path", c.Request.URL.Path, "user_agent", logged)
	service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalFeatureGate)
	c.Header("X-Sub2api-Reject-Reason", ZhipuClientRejectReason)
	AnthropicErrorWriter(c, http.StatusForbidden, ZhipuClientRejectMessage)
	c.Abort()
	return false
}
