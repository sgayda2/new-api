package dto

import (
	"encoding/json"
	"net/http"

	"github.com/QuantumNous/new-api/relaykit/types"
)

// CustomRelayRequest carries an arbitrary JSON payload for a custom meta.relay route.
// RawBody preserves the original JSON bytes so custom fields are forwarded intact.
type CustomRelayRequest struct {
	Model   string          `json:"model,omitempty"`
	Stream  *bool           `json:"stream,omitempty"`
	RawBody json.RawMessage `json:"-"`
}

func (r *CustomRelayRequest) GetTokenCountMeta() *types.TokenCountMeta {
	combineText := ""
	if len(r.RawBody) > 0 {
		combineText = string(r.RawBody)
	}
	return &types.TokenCountMeta{
		CombineText: combineText,
		TokenType:   types.TokenTypeTokenizer,
	}
}

func (r *CustomRelayRequest) IsStream(_ *http.Request) bool {
	return r.Stream != nil && *r.Stream
}

func (r *CustomRelayRequest) SetModelName(modelName string) {
	if modelName != "" {
		r.Model = modelName
	}
}
