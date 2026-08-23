package tcpinfo

import (
	"context"

	handlersinfo "own-kafka/internal/tcp/handlers/info"
	"github.com/google/uuid"
)

func (a infoAPI) Fetch(ctx context.Context, in *handlersinfo.FetchRequest) (*handlersinfo.FetchResponse, error){
	topicIDs := make([]uuid.UUID, 0, len(in.Topics))
	for _, topic := range in.Topics{
		topicIDs = append(topicIDs, topic.TopicID)
	}

	topicsResp := make([]handlersinfo.FetchTopicResponse,0,len(topicIDs))
	for _, topicID := range topicIDs{
		topicsResp = append(topicsResp, handlersinfo.FetchTopicResponse{
			TopicID: topicID,
			Partitions: []handlersinfo.FetchPartitionResponse{
				{
					PartitionIndex: 0,
					ErrorCode: int16(UnknownTopicId),
				},
			},
		})
	}

	return &handlersinfo.FetchResponse{
		ThrottleTimeMs: 0,
		ErrorCode: 0,
		SessionID: in.SessionID,
		Topics: topicsResp,
		TagBuffer:      uint8(0),
	}, nil
}
