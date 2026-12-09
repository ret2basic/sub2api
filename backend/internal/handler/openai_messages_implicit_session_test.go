package handler

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// 2026-12-09：客户端没带任何会话信号时（contract-saber 的 httpx 直调），会话哈希只能按内容算，
// 这样的请求不占智谱号的会话名额。
func TestOpenAIMessagesSessionIsImplicit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	newCtx := func(headers map[string]string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		for k, v := range headers {
			c.Request.Header.Set(k, v)
		}
		return c
	}
	plain := []byte(`{"model":"glm-5.4","messages":[{"role":"user","content":"hi"}]}`)
	withUser := []byte(`{"model":"glm-5.4","metadata":{"user_id":"user_abc_account__session_123"},"messages":[]}`)

	require.True(t, openAIMessagesSessionIsImplicit(newCtx(nil), "content-hash", "", plain))
	require.False(t, openAIMessagesSessionIsImplicit(newCtx(nil), "", "", plain), "no hash, nothing to mark")
	require.False(t, openAIMessagesSessionIsImplicit(newCtx(nil), "hash", "cache-key", plain), "explicit session header or prompt_cache_key")
	require.False(t, openAIMessagesSessionIsImplicit(newCtx(map[string]string{"X-Claude-Code-Session-Id": "0c6e2f8a-1b2c-4d5e-8f90-123456789abc"}), "hash", "", plain), "Claude Code session header")
	require.False(t, openAIMessagesSessionIsImplicit(newCtx(nil), "hash", "", withUser), "metadata.user_id is visible upstream")
}
