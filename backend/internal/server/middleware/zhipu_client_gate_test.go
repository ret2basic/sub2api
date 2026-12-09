package middleware

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func runZhipuClientGate(t *testing.T, allow []string, platform, method, userAgent string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(func(c *gin.Context) {
		if platform != "" {
			c.Set(string(ContextKeyAPIKey), &service.APIKey{ID: 2, Group: &service.Group{Platform: platform}})
		}
		c.Next()
	})
	r.Use(ZhipuClientGate(allow))
	handler := func(c *gin.Context) { c.String(http.StatusOK, "ok") }
	r.POST("/v1/messages", handler)
	r.GET("/v1/models", handler)
	path := "/v1/messages"
	if method == http.MethodGet {
		path = "/v1/models"
	}
	req := httptest.NewRequest(method, path, strings.NewReader(`{}`))
	if userAgent != "" {
		req.Header.Set("User-Agent", userAgent)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestZhipuClientGate(t *testing.T) {
	allow := []string{"claude-cli/", "ZCode/", " "}

	for _, ua := range []string{"claude-cli/2.1.340 (external, sdk-cli)", "ZCode/4.0.0 (linux)"} {
		require.Equal(t, http.StatusOK, runZhipuClientGate(t, allow, service.PlatformZhipu, http.MethodPost, ua).Code, ua)
	}

	for _, ua := range []string{"python-httpx/0.29.0", "Python-urllib/3.14", "curl/8.18.0", "node", "", "Claude-CLI/2.1.0", "xclaude-cli/1"} {
		w := runZhipuClientGate(t, allow, service.PlatformZhipu, http.MethodPost, ua)
		require.Equal(t, http.StatusForbidden, w.Code, ua)
		require.Equal(t, ZhipuClientRejectReason, w.Header().Get("X-Sub2api-Reject-Reason"))
		var body struct {
			Type  string `json:"type"`
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		require.Equal(t, "error", body.Type)
		require.Equal(t, "permission_error", body.Error.Type)
		require.True(t, strings.HasPrefix(body.Error.Message, "sub2api: GLM subscription accepts only supported coding tools"))
	}

	// GET（模型列表等）、非智谱分组、没有分组信息、空名单都不检查。
	require.Equal(t, http.StatusOK, runZhipuClientGate(t, allow, service.PlatformZhipu, http.MethodGet, "python-httpx/0.29.0").Code)
	require.Equal(t, http.StatusOK, runZhipuClientGate(t, allow, service.PlatformGrok, http.MethodPost, "python-httpx/0.29.0").Code)
	require.Equal(t, http.StatusOK, runZhipuClientGate(t, allow, "", http.MethodPost, "python-httpx/0.29.0").Code)
	require.Equal(t, http.StatusOK, runZhipuClientGate(t, nil, service.PlatformZhipu, http.MethodPost, "python-httpx/0.29.0").Code)
	require.Equal(t, http.StatusOK, runZhipuClientGate(t, []string{" "}, service.PlatformZhipu, http.MethodPost, "python-httpx/0.29.0").Code)
}
