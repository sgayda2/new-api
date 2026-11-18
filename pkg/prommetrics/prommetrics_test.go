package prommetrics

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPromMetricsRenderingAndAuth(t *testing.T) {
	gin.SetMode(gin.TestMode)
	t.Setenv("METRICS_ENABLED", "true")
	t.Setenv("METRICS_BEARER_TOKEN", "")
	resetForTest()

	ObserveRelay("adrian-auto", "default", true, 42, true, 12)
	ObserveRelay("adrian-auto", "default", false, 350, false, 0)
	ObserveConsume("adrian-auto", "default", 15, false, 120, 45)
	ObserveChannelError("adrian-auto", "default", 15)

	engine := gin.New()
	engine.GET("/metrics", Handler(func() []ChannelSnapshot {
		return []ChannelSnapshot{
			{ID: 15, Name: `router "main"`, Type: 61, Status: 1},
		}
	}))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	engine.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()
	assert.Contains(t, body, "newapi_up 1")
	assert.Contains(t, body, `newapi_relay_requests_total{model="adrian-auto",group="default",outcome="success"} 1`)
	assert.Contains(t, body, `newapi_relay_requests_total{model="adrian-auto",group="default",outcome="error"} 1`)
	assert.Contains(t, body, `newapi_relay_latency_ms_bucket{model="adrian-auto",group="default",le="50"} 1`)
	assert.Contains(t, body, `newapi_relay_latency_ms_bucket{model="adrian-auto",group="default",le="500"} 2`)
	assert.Contains(t, body, `newapi_relay_latency_ms_bucket{model="adrian-auto",group="default",le="+Inf"} 2`)
	assert.Contains(t, body, `newapi_relay_latency_ms_sum{model="adrian-auto",group="default"} 392`)
	assert.Contains(t, body, `newapi_relay_ttft_ms_count{model="adrian-auto",group="default"} 1`)
	assert.Contains(t, body, `newapi_consume_requests_total{model="adrian-auto",group="default",channel_id="15",is_stream="false"} 1`)
	assert.Contains(t, body, `newapi_tokens_total{model="adrian-auto",group="default",channel_id="15",direction="prompt"} 120`)
	assert.Contains(t, body, `newapi_tokens_total{model="adrian-auto",group="default",channel_id="15",direction="completion"} 45`)
	assert.Contains(t, body, `newapi_channel_errors_total{model="adrian-auto",group="default",channel_id="15"} 1`)
	assert.Contains(t, body, `newapi_channel_status{channel_id="15",channel_name="router \"main\"",channel_type="61"} 1`)

	// Bearer token enforcement when configured
	t.Setenv("METRICS_BEARER_TOKEN", "secret-scrape-token")
	unauth := httptest.NewRecorder()
	engine.ServeHTTP(unauth, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Equal(t, http.StatusUnauthorized, unauth.Code)

	wrong := httptest.NewRecorder()
	wrongReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	wrongReq.Header.Set("Authorization", "Bearer wrong")
	engine.ServeHTTP(wrong, wrongReq)
	assert.Equal(t, http.StatusUnauthorized, wrong.Code)

	authed := httptest.NewRecorder()
	authReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	authReq.Header.Set("Authorization", "Bearer secret-scrape-token")
	engine.ServeHTTP(authed, authReq)
	assert.Equal(t, http.StatusOK, authed.Code)
}

func TestPromMetricsDisabledByDefault(t *testing.T) {
	gin.SetMode(gin.TestMode)
	t.Setenv("METRICS_ENABLED", "")
	resetForTest()

	assert.False(t, Enabled())
	ObserveRelay("gpt-4o", "default", true, 10, false, 0)
	engine := gin.New()
	engine.GET("/metrics", Handler(nil))
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Equal(t, http.StatusNotFound, rec.Code)
}
