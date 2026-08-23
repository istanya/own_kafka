package tcpinfo

import (
	"context"
	"fmt"

	"own-kafka/internal/domain"
	tcpserver "own-kafka/internal/tcp"
)

type TopicServiceI interface {
	GetTopicsByNames(ctx context.Context, names []string) (map[string]domain.Topic, error)
}

type infoAPI struct {
	tcpicService TopicServiceI
}

func Register(tcpServer *tcpserver.Server, topicService TopicServiceI) error {
	infoAPI := infoAPI{tcpicService: topicService}

	apiVersions, ok:= API_VERSION[LAST_API_VERSION]
	if !ok{
		return fmt.Errorf("api version %d not found", LAST_API_VERSION)
	}

	for _, apiVersion:= range apiVersions {
		methodDesc := &tcpserver.MethodDesc{
			MethodNum:   apiVersion.ApiKey,
			Handler:     apiVersion.Handler,
			ServiceImpl: infoAPI,
		}
		err := tcpServer.RegisterService([]*tcpserver.MethodDesc{methodDesc})
		if err != nil {
			return fmt.Errorf("failed to register service for api key %d: %w", apiVersion.ApiKey, err)
		}
	}
	return nil
}
