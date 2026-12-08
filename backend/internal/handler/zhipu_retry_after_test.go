package handler

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func zhipuRetryAfterContext() (*gin.Context, *httptest.ResponseRecorder) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	return c, rec
}

// A held account answers with its remaining hold, which can exceed upstream's
// 300-second cap; the gateway set it itself, so it reaches the client unchanged.
func TestCopyZhipuFailoverRetryAfterKeepsTheFairUseHold(t *testing.T) {
	c, rec := zhipuRetryAfterContext()
	failoverErr := &service.UpstreamFailoverError{
		StatusCode: http.StatusTooManyRequests, ClientStatusCode: http.StatusTooManyRequests,
		Reason:          service.ZhipuFairUseReason,
		ResponseHeaders: http.Header{"Retry-After": {"82800"}},
	}
	applyRateLimitRetryAfter(c, failoverErr, nil)
	copyZhipuFailoverRetryAfter(c, failoverErr)
	require.Equal(t, "82800", rec.Header().Get("Retry-After"))
}

// Zhipu 1305 overload comes back as 529 with Retry-After 30, which upstream's
// 429-only helper would drop.
func TestCopyZhipuFailoverRetryAfterKeepsTheOverloadBackoff(t *testing.T) {
	c, rec := zhipuRetryAfterContext()
	failoverErr := &service.UpstreamFailoverError{
		StatusCode: 529, ClientStatusCode: 529,
		ResponseHeaders: http.Header{"Retry-After": {"30"}},
	}
	applyRateLimitRetryAfter(c, failoverErr, nil)
	copyZhipuFailoverRetryAfter(c, failoverErr)
	require.Equal(t, "30", rec.Header().Get("Retry-After"))
}

// Other upstream errors keep upstream's policy: no Retry-After for a 503.
func TestCopyZhipuFailoverRetryAfterLeavesOtherErrorsToUpstream(t *testing.T) {
	c, rec := zhipuRetryAfterContext()
	failoverErr := &service.UpstreamFailoverError{
		StatusCode: http.StatusServiceUnavailable, ClientStatusCode: http.StatusServiceUnavailable,
		ResponseHeaders: http.Header{"Retry-After": {"120"}},
	}
	applyRateLimitRetryAfter(c, failoverErr, nil)
	copyZhipuFailoverRetryAfter(c, failoverErr)
	require.Empty(t, rec.Header().Get("Retry-After"))
}

func TestCopyZhipuFailoverRetryAfterRejectsNonNumericValues(t *testing.T) {
	c, rec := zhipuRetryAfterContext()
	failoverErr := &service.UpstreamFailoverError{
		StatusCode: 529, Reason: service.ZhipuFairUseReason,
		ResponseHeaders: http.Header{"Retry-After": {"30\r\nX-Injected: 1"}},
	}
	copyZhipuFailoverRetryAfter(c, failoverErr)
	require.Empty(t, rec.Header().Get("Retry-After"))
}
