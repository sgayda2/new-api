package relay

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relay/requestplugin"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
)

// CustomRelayHelper serves custom meta.relay routes on Type-61 provider plugin
// and Type-58 Advanced Custom channels while preserving arbitrary request and
// response JSON schemas.
func CustomRelayHelper(c *gin.Context, info *relaycommon.RelayInfo) (newAPIError *types.NewAPIError) {
	info.InitChannelMeta(c)

	if info.ApiType != constant.APITypeProviderPlugin && !constant.IsAdvancedCustomChannel(info.ChannelType) {
		return types.NewError(
			fmt.Errorf("channel does not support custom route %s", c.Request.URL.Path),
			types.ErrorCodeInvalidRequest,
		)
	}

	request, ok := info.Request.(*dto.CustomRelayRequest)
	if !ok {
		return types.NewErrorWithStatusCode(
			fmt.Errorf("invalid request type, expected *dto.CustomRelayRequest, got %T", info.Request),
			types.ErrorCodeInvalidRequest,
			http.StatusBadRequest,
			types.ErrOptionWithSkipRetry(),
		)
	}

	if err := helper.ModelMappedHelper(c, info, request); err != nil {
		return types.NewError(err, types.ErrorCodeChannelModelMappedError, types.ErrOptionWithSkipRetry())
	}

	jsonData := []byte(request.RawBody)
	if ojson.ValidBytes(jsonData) && ojson.GetBytesNoCopy(jsonData, "model").Exists() {
		rewritten, err := buildAlphaSearchRequestBody(jsonData, info.OriginModelName, info.UpstreamModelName)
		if err != nil {
			return types.NewError(err, types.ErrorCodeConvertRequestFailed, types.ErrOptionWithSkipRetry())
		}
		jsonData = rewritten
	}

	if jsonData, newAPIError = requestplugin.Outbound(c, info, jsonData); newAPIError != nil {
		return newAPIError
	}
	if len(info.ParamOverride) > 0 {
		var err error
		jsonData, err = relaycommon.ApplyParamOverrideWithRelayInfo(jsonData, info)
		if err != nil {
			return newAPIErrorFromParamOverride(err)
		}
	}
	if newAPIError = requestplugin.Egress(c, info, jsonData); newAPIError != nil {
		return newAPIError
	}

	logger.LogDebug(c, "custom relay requestBody: %s", jsonData)
	body, closer, err := relaycommon.NewOutboundJSONBody(jsonData)
	if err != nil {
		return types.NewError(err, types.ErrorCodeConvertRequestFailed, types.ErrOptionWithSkipRetry())
	}
	defer closer.Close()

	adaptor := GetAdaptor(info.ApiType)
	if adaptor == nil {
		return types.NewError(fmt.Errorf("invalid api type: %d", info.ApiType), types.ErrorCodeInvalidApiType, types.ErrOptionWithSkipRetry())
	}
	adaptor.Init(info)

	resp, err := adaptor.DoRequest(c, info, body)
	if err != nil {
		var existing *types.NewAPIError
		if errors.As(err, &existing) {
			return existing
		}
		return types.NewOpenAIError(err, types.ErrorCodeDoRequestFailed, http.StatusInternalServerError)
	}

	statusCodeMappingStr := c.GetString("status_code_mapping")
	httpResp, ok := resp.(*http.Response)
	if !ok || httpResp == nil {
		return types.NewOpenAIError(errors.New("invalid http response"), types.ErrorCodeDoRequestFailed, http.StatusInternalServerError)
	}
	defer httpResp.Body.Close()

	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		newAPIError = service.RelayErrorHandler(c.Request.Context(), httpResp, false)
		service.ResetStatusCode(newAPIError, statusCodeMappingStr)
		return newAPIError
	}

	contentType := httpResp.Header.Get("Content-Type")
	if strings.HasPrefix(strings.ToLower(contentType), "text/event-stream") {
		info.IsStream = true
		c.Writer.Header().Set("Content-Type", contentType)
		c.Writer.Header().Set("Cache-Control", "no-cache")
		c.Writer.WriteHeader(httpResp.StatusCode)
		flusher, _ := c.Writer.(http.Flusher)
		buf := make([]byte, 4096)
		first := true
		for {
			n, readErr := httpResp.Body.Read(buf)
			if n > 0 {
				if first {
					info.SetFirstResponseTime()
					first = false
				}
				if _, writeErr := c.Writer.Write(buf[:n]); writeErr != nil {
					break
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
			if readErr != nil {
				break
			}
		}
		service.PostTextConsumeQuota(c, info, &dto.Usage{}, nil)
		return nil
	}

	responseBody, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return types.NewOpenAIError(err, types.ErrorCodeReadResponseBodyFailed, http.StatusInternalServerError, types.ErrOptionWithSkipRetry())
	}
	if contentType != "" {
		c.Writer.Header().Set("Content-Type", contentType)
	} else {
		c.Writer.Header().Set("Content-Type", "application/json")
	}
	c.Writer.WriteHeader(httpResp.StatusCode)
	_, _ = c.Writer.Write(responseBody)

	usage := &dto.Usage{}
	if ojson.ValidBytes(responseBody) {
		usageRes := ojson.GetBytesNoCopy(responseBody, "usage")
		if usageRes.Exists() && usageRes.IsObject() {
			if p := int(usageRes.Get("prompt_tokens").Int()); p > 0 {
				usage.PromptTokens = p
			}
			if comp := int(usageRes.Get("completion_tokens").Int()); comp > 0 {
				usage.CompletionTokens = comp
			}
			if tot := int(usageRes.Get("total_tokens").Int()); tot > 0 {
				usage.TotalTokens = tot
			} else {
				usage.TotalTokens = usage.PromptTokens + usage.CompletionTokens
			}
		}
	}
	service.PostTextConsumeQuota(c, info, usage, nil)
	return nil
}
