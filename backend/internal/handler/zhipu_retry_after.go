package handler

import (
	"net/http"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// copyZhipuFailoverRetryAfter keeps the Retry-After the gateway computed for its
// own Zhipu decisions (fuhrer, 2026-12-09 rebase onto v0.2.28).
//
// Upstream replaced copyFailoverRetryAfter with applyRateLimitRetryAfter, which
// forwards Retry-After only for HTTP 429 and caps it at 300 seconds. Two Zhipu
// answers carry a value the gateway set itself and the clients rely on:
//   - fair use (1313): 429 with the hold's remaining seconds or 30 while the account
//     is single-lane, or 503 with 30 when Redis is unreachable;
//   - shared model overload (1305): 529 with 30.
//
// Both are local, trusted integers, so they are sent unchanged as before.
func copyZhipuFailoverRetryAfter(c *gin.Context, failoverErr *service.UpstreamFailoverError) {
	if c == nil || failoverErr == nil {
		return
	}
	if failoverErr.Reason != service.ZhipuFairUseReason && failoverErr.StatusCode != 529 {
		return
	}
	value := strings.TrimSpace(http.Header(failoverErr.ResponseHeaders).Get("Retry-After"))
	if value == "" || len(value) > 16 {
		return
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return
		}
	}
	c.Header("Retry-After", value)
}
