package tcpinfo

import (
	"context"

	handlersinfo "own-kafka/internal/tcp/handlers/info"
)


func (a infoAPI) ApiVersion(ctx context.Context, apiVersion int) (*handlersinfo.ApiVersionsBodyResponse, error) {
	var errorCode uint16 = 0
	if apiVersion > 4 {
		errorCode = 35
	}

	apiVersions, _ := API_VERSION[apiVersion]

	apiVersionsResp := make([]handlersinfo.ApiVersionResponse, 0, len(apiVersions))
	for _, apiVersion := range apiVersions {
		apiVersionResp := handlersinfo.ApiVersionResponse{
			ApiKey:     apiVersion.ApiKey,
			MinVersion: apiVersion.MinVersion,
			MaxVersion: apiVersion.MaxVersion,
			TagBuffer:  0,
		}
		apiVersionsResp = append(apiVersionsResp, apiVersionResp)
	}

	return &handlersinfo.ApiVersionsBodyResponse{
		ErrorCode:   errorCode,
		ArrayLength: uint8(len(apiVersionsResp)+1),
		ApiVersions: apiVersionsResp,
		ThrottleTimeMs: 0,
		TagBuffer:      0,
	}, nil
}