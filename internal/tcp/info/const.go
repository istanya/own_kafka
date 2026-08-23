package tcpinfo

import (
	tcpserver "own-kafka/internal/tcp"
	handlersinfo "own-kafka/internal/tcp/handlers/info"
)
type ApiVersion struct {
	ApiKey     uint16
	MinVersion uint16
	MaxVersion uint16
	Handler     tcpserver.MethodHandler
}

const LAST_API_VERSION int = 4

var API_VERSION map[int][]ApiVersion = map[int][]ApiVersion{
		4:{
			{
				ApiKey:     1,
				MinVersion: 0,
				MaxVersion: 16,
				Handler:     handlersinfo.FetchHandler,
			},
			{
				ApiKey:     18,
				MinVersion: 0,
				MaxVersion: 4,
				Handler:     handlersinfo.InfoApiVersionHandler,
			},
			{
				ApiKey:     75,
				MinVersion: 0,
				MaxVersion: 0,
				Handler:     handlersinfo.InfoDescribeTopicPartitionsHandler,
			},
		},
	}