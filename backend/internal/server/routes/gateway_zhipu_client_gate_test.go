package routes

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	servermiddleware "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 智谱分组的推理入口（带 /v1 的、根路径别名、codex 直连）都挂了客户端闸；pool-capacity 不受影响。
func TestGatewayRoutesZhipuClientGate(t *testing.T) {
	cfg := &config.Config{Gateway: config.GatewayConfig{
		MaxBodySize:          1024 * 1024,
		TextMaxBodySize:      1024 * 1024,
		ZhipuClientAllowlist: []string{"claude-cli/", "ZCode/"},
	}}
	router := newGatewayRoutesTestRouterWithConfig(cfg, service.PlatformZhipu)
	body := `{"model":"glm-5.4","messages":[{"role":"user","content":"hi"}]}`
	for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens", "/messages/count_tokens", "/v1/chat/completions", "/responses", "/backend-api/codex/responses"} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", "python-httpx/0.29.0")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code, path)
		require.Equal(t, servermiddleware.ZhipuClientRejectReason, w.Header().Get("X-Sub2api-Reject-Reason"), path)
	}

	// 别的平台不检查。
	grokRouter := newGatewayRoutesTestRouterWithConfig(cfg, service.PlatformGrok)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"grok-4.7","messages":[]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "python-httpx/0.29.0")
	w := httptest.NewRecorder()
	require.NotPanics(t, func() { grokRouter.ServeHTTP(w, req) })
	require.Empty(t, w.Header().Get("X-Sub2api-Reject-Reason"))
}
