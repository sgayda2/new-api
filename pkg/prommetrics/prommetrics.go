package prommetrics

import (
	"crypto/subtle"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

// ChannelSnapshot describes the current routing state of one channel.
type ChannelSnapshot struct {
	ID     int
	Name   string
	Type   int
	Status int
}

var (
	startTimeUnix = float64(time.Now().UnixNano()) / 1e9

	latencyBuckets = []float64{10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000}
	ttftBuckets    = []float64{10, 25, 50, 100, 200, 500, 1000, 2500, 5000, 10000, 30000}
)

type relayKey struct {
	model   string
	group   string
	outcome string
}

type modelGroupKey struct {
	model string
	group string
}

type consumeKey struct {
	model     string
	group     string
	channelID int
	isStream  bool
}

type tokenKey struct {
	model     string
	group     string
	channelID int
	direction string
}

type channelErrorKey struct {
	model     string
	group     string
	channelID int
}

type histogramSeries struct {
	bounds  []float64
	counts  []uint64
	sum     float64
	total   uint64
}

func newHistogramSeries(bounds []float64) *histogramSeries {
	return &histogramSeries{
		bounds: bounds,
		counts: make([]uint64, len(bounds)),
	}
}

func (h *histogramSeries) observe(value float64) {
	if value < 0 {
		value = 0
	}
	for i, bound := range h.bounds {
		if value <= bound {
			h.counts[i]++
		}
	}
	h.sum += value
	h.total++
}

type registry struct {
	mu            sync.RWMutex
	relayRequests map[relayKey]uint64
	relayLatency  map[modelGroupKey]*histogramSeries
	relayTTFT     map[modelGroupKey]*histogramSeries
	consumeReqs   map[consumeKey]uint64
	tokens        map[tokenKey]uint64
	channelErrors map[channelErrorKey]uint64
}

func newRegistry() *registry {
	return &registry{
		relayRequests: make(map[relayKey]uint64),
		relayLatency:  make(map[modelGroupKey]*histogramSeries),
		relayTTFT:     make(map[modelGroupKey]*histogramSeries),
		consumeReqs:   make(map[consumeKey]uint64),
		tokens:        make(map[tokenKey]uint64),
		channelErrors: make(map[channelErrorKey]uint64),
	}
}

var defaultRegistry = newRegistry()

// Enabled reports whether Prometheus /metrics exposition is enabled via METRICS_ENABLED.
func Enabled() bool {
	val := strings.TrimSpace(os.Getenv("METRICS_ENABLED"))
	return strings.EqualFold(val, "true") || val == "1"
}

func resetForTest() {
	defaultRegistry = newRegistry()
}

// ObserveRelay records one completed relay attempt outcome, latency, and optional TTFT.
func ObserveRelay(modelName, group string, success bool, latencyMs int64, hasTtft bool, ttftMs int64) {
	if !Enabled() {
		return
	}
	defaultRegistry.observeRelay(modelName, group, success, latencyMs, hasTtft, ttftMs)
}

func (r *registry) observeRelay(modelName, group string, success bool, latencyMs int64, hasTtft bool, ttftMs int64) {
	if modelName == "" {
		modelName = "unknown"
	}
	if group == "" {
		group = "default"
	}
	outcome := "error"
	if success {
		outcome = "success"
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.relayRequests[relayKey{model: modelName, group: group, outcome: outcome}]++

	mg := modelGroupKey{model: modelName, group: group}
	latHist := r.relayLatency[mg]
	if latHist == nil {
		latHist = newHistogramSeries(latencyBuckets)
		r.relayLatency[mg] = latHist
	}
	latHist.observe(float64(latencyMs))

	if hasTtft {
		ttftHist := r.relayTTFT[mg]
		if ttftHist == nil {
			ttftHist = newHistogramSeries(ttftBuckets)
			r.relayTTFT[mg] = ttftHist
		}
		ttftHist.observe(float64(ttftMs))
	}
}

// ObserveConsume records one consumed relay request and its prompt/completion tokens.
func ObserveConsume(modelName, group string, channelID int, isStream bool, promptTokens, completionTokens int) {
	if !Enabled() {
		return
	}
	defaultRegistry.observeConsume(modelName, group, channelID, isStream, promptTokens, completionTokens)
}

func (r *registry) observeConsume(modelName, group string, channelID int, isStream bool, promptTokens, completionTokens int) {
	if modelName == "" {
		modelName = "unknown"
	}
	if group == "" {
		group = "default"
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.consumeReqs[consumeKey{model: modelName, group: group, channelID: channelID, isStream: isStream}]++
	if promptTokens > 0 {
		r.tokens[tokenKey{model: modelName, group: group, channelID: channelID, direction: "prompt"}] += uint64(promptTokens)
	}
	if completionTokens > 0 {
		r.tokens[tokenKey{model: modelName, group: group, channelID: channelID, direction: "completion"}] += uint64(completionTokens)
	}
}

// ObserveChannelError records one upstream/channel error occurrence.
func ObserveChannelError(modelName, group string, channelID int) {
	if !Enabled() {
		return
	}
	defaultRegistry.observeChannelError(modelName, group, channelID)
}

func (r *registry) observeChannelError(modelName, group string, channelID int) {
	if modelName == "" {
		modelName = "unknown"
	}
	if group == "" {
		group = "default"
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.channelErrors[channelErrorKey{model: modelName, group: group, channelID: channelID}]++
}

// Handler returns the Gin handler serving Prometheus metrics in text exposition format 0.0.4.
func Handler(channelsFn func() []ChannelSnapshot) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !Enabled() {
			c.Status(http.StatusNotFound)
			return
		}
		if expected := strings.TrimSpace(os.Getenv("METRICS_BEARER_TOKEN")); expected != "" {
			if !matchBearerToken(c.GetHeader("Authorization"), expected) {
				c.AbortWithStatus(http.StatusUnauthorized)
				return
			}
		}
		var channels []ChannelSnapshot
		if channelsFn != nil {
			channels = channelsFn()
		}
		body := defaultRegistry.render(channels)
		c.Data(http.StatusOK, "text/plain; version=0.0.4; charset=utf-8", []byte(body))
	}
}

func matchBearerToken(authHeader, expected string) bool {
	parts := strings.Fields(strings.TrimSpace(authHeader))
	var token string
	if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
		token = parts[1]
	} else if len(parts) == 1 {
		token = parts[0]
	} else {
		return false
	}
	return len(token) == len(expected) && subtle.ConstantTimeCompare([]byte(token), []byte(expected)) == 1
}

func escapeLabel(value string) string {
	var b strings.Builder
	b.Grow(len(value))
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(value[i])
		}
	}
	return b.String()
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func (r *registry) render(channels []ChannelSnapshot) string {
	var b strings.Builder

	b.WriteString("# HELP newapi_up Whether the new-api server is up.\n")
	b.WriteString("# TYPE newapi_up gauge\n")
	b.WriteString("newapi_up 1\n")

	b.WriteString("# HELP newapi_start_time_seconds Start time of the new-api process since unix epoch in seconds.\n")
	b.WriteString("# TYPE newapi_start_time_seconds gauge\n")
	fmt.Fprintf(&b, "newapi_start_time_seconds %s\n", formatFloat(startTimeUnix))

	r.mu.RLock()
	defer r.mu.RUnlock()

	b.WriteString("# HELP newapi_relay_requests_total Total relay requests processed.\n")
	b.WriteString("# TYPE newapi_relay_requests_total counter\n")
	relayKeys := make([]relayKey, 0, len(r.relayRequests))
	for k := range r.relayRequests {
		relayKeys = append(relayKeys, k)
	}
	sort.Slice(relayKeys, func(i, j int) bool {
		if relayKeys[i].model != relayKeys[j].model {
			return relayKeys[i].model < relayKeys[j].model
		}
		if relayKeys[i].group != relayKeys[j].group {
			return relayKeys[i].group < relayKeys[j].group
		}
		return relayKeys[i].outcome < relayKeys[j].outcome
	})
	for _, k := range relayKeys {
		fmt.Fprintf(&b, "newapi_relay_requests_total{model=%q,group=%q,outcome=%q} %d\n",
			k.model, k.group, k.outcome, r.relayRequests[k])
	}

	renderHistogram(&b, "newapi_relay_latency_ms", "End-to-end relay latency in milliseconds.", r.relayLatency)
	renderHistogram(&b, "newapi_relay_ttft_ms", "Time to first token for streaming relay requests in milliseconds.", r.relayTTFT)

	b.WriteString("# HELP newapi_consume_requests_total Total consumed relay requests.\n")
	b.WriteString("# TYPE newapi_consume_requests_total counter\n")
	consumeKeys := make([]consumeKey, 0, len(r.consumeReqs))
	for k := range r.consumeReqs {
		consumeKeys = append(consumeKeys, k)
	}
	sort.Slice(consumeKeys, func(i, j int) bool {
		if consumeKeys[i].model != consumeKeys[j].model {
			return consumeKeys[i].model < consumeKeys[j].model
		}
		if consumeKeys[i].group != consumeKeys[j].group {
			return consumeKeys[i].group < consumeKeys[j].group
		}
		if consumeKeys[i].channelID != consumeKeys[j].channelID {
			return consumeKeys[i].channelID < consumeKeys[j].channelID
		}
		return !consumeKeys[i].isStream && consumeKeys[j].isStream
	})
	for _, k := range consumeKeys {
		fmt.Fprintf(&b, "newapi_consume_requests_total{model=\"%s\",group=\"%s\",channel_id=\"%d\",is_stream=\"%t\"} %d\n",
			escapeLabel(k.model), escapeLabel(k.group), k.channelID, k.isStream, r.consumeReqs[k])
	}

	b.WriteString("# HELP newapi_tokens_total Total tokens billed across relay requests.\n")
	b.WriteString("# TYPE newapi_tokens_total counter\n")
	tokKeys := make([]tokenKey, 0, len(r.tokens))
	for k := range r.tokens {
		tokKeys = append(tokKeys, k)
	}
	sort.Slice(tokKeys, func(i, j int) bool {
		if tokKeys[i].model != tokKeys[j].model {
			return tokKeys[i].model < tokKeys[j].model
		}
		if tokKeys[i].group != tokKeys[j].group {
			return tokKeys[i].group < tokKeys[j].group
		}
		if tokKeys[i].channelID != tokKeys[j].channelID {
			return tokKeys[i].channelID < tokKeys[j].channelID
		}
		return tokKeys[i].direction < tokKeys[j].direction
	})
	for _, k := range tokKeys {
		fmt.Fprintf(&b, "newapi_tokens_total{model=\"%s\",group=\"%s\",channel_id=\"%d\",direction=\"%s\"} %d\n",
			escapeLabel(k.model), escapeLabel(k.group), k.channelID, escapeLabel(k.direction), r.tokens[k])
	}

	b.WriteString("# HELP newapi_channel_errors_total Total channel error events recorded.\n")
	b.WriteString("# TYPE newapi_channel_errors_total counter\n")
	errKeys := make([]channelErrorKey, 0, len(r.channelErrors))
	for k := range r.channelErrors {
		errKeys = append(errKeys, k)
	}
	sort.Slice(errKeys, func(i, j int) bool {
		if errKeys[i].model != errKeys[j].model {
			return errKeys[i].model < errKeys[j].model
		}
		if errKeys[i].group != errKeys[j].group {
			return errKeys[i].group < errKeys[j].group
		}
		return errKeys[i].channelID < errKeys[j].channelID
	})
	for _, k := range errKeys {
		fmt.Fprintf(&b, "newapi_channel_errors_total{model=\"%s\",group=\"%s\",channel_id=\"%d\"} %d\n",
			escapeLabel(k.model), escapeLabel(k.group), k.channelID, r.channelErrors[k])
	}

	b.WriteString("# HELP newapi_channel_status Channel status code (1=enabled, 2=disabled, 3=auto_disabled).\n")
	b.WriteString("# TYPE newapi_channel_status gauge\n")
	sortedChannels := append([]ChannelSnapshot(nil), channels...)
	sort.Slice(sortedChannels, func(i, j int) bool { return sortedChannels[i].ID < sortedChannels[j].ID })
	for _, ch := range sortedChannels {
		fmt.Fprintf(&b, "newapi_channel_status{channel_id=\"%d\",channel_name=\"%s\",channel_type=\"%d\"} %d\n",
			ch.ID, escapeLabel(ch.Name), ch.Type, ch.Status)
	}

	return b.String()
}

func renderHistogram(b *strings.Builder, name, help string, data map[modelGroupKey]*histogramSeries) {
	fmt.Fprintf(b, "# HELP %s %s\n", name, help)
	fmt.Fprintf(b, "# TYPE %s histogram\n", name)
	keys := make([]modelGroupKey, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].model != keys[j].model {
			return keys[i].model < keys[j].model
		}
		return keys[i].group < keys[j].group
	})
	for _, k := range keys {
		hist := data[k]
		mEsc, gEsc := escapeLabel(k.model), escapeLabel(k.group)
		for idx, bound := range hist.bounds {
			fmt.Fprintf(b, "%s_bucket{model=\"%s\",group=\"%s\",le=\"%s\"} %d\n",
				name, mEsc, gEsc, formatFloat(bound), hist.counts[idx])
		}
		fmt.Fprintf(b, "%s_bucket{model=\"%s\",group=\"%s\",le=\"+Inf\"} %d\n",
			name, mEsc, gEsc, hist.total)
		fmt.Fprintf(b, "%s_sum{model=\"%s\",group=\"%s\"} %s\n",
			name, mEsc, gEsc, formatFloat(hist.sum))
		fmt.Fprintf(b, "%s_count{model=\"%s\",group=\"%s\"} %d\n",
			name, mEsc, gEsc, hist.total)
	}
}
