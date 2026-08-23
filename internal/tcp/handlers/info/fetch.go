package handlersinfo

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"

	"own-kafka/internal/tcp/handlers"
	"github.com/google/uuid"
)

type FetchI interface {
	// Fetch
	Fetch(ctx context.Context, in *FetchRequest) (*FetchResponse, error)
}

type FetchRequest struct {
	// MaxWaitMs is the maximum time in milliseconds to wait for the response, encoded as an 4-byte big-endian integer.
	MaxWaitMs int32
	// MinBytes is the minimum bytes to accumulate in the response, encoded as an 4-byte big-endian integer.
	MinBytes int32
	// MaxBytes is the maximum bytes to fetch, encoded as an 4-byte big-endian integer.
	MaxBytes int32
	// IsolationLevel this setting controls the visibility of transactional records, encoded as an 1-byte integer.
	IsolationLevel int8
	// SessionID is the fetch session ID, encoded as an 4-byte big-endian integer.
	SessionID int32
	// SessionEpoch is the fetch session epoch, which is used for ordering requests in a session, encoded as an 4-byte big-endian integer.
	SessionEpoch int32
	// TopicsLength is the length of the topics array + 1, encoded as an unsigned varint.
	TopicsLength uint8
	// Topics is the list of topic to fetch.
	Topics []FetchTopicRequest
	// ForgottenTopicsDataLength is the length of the ForgottenTopicsDataLength array + 1, encoded as an unsigned varint.
	ForgottenTopicsDataLength uint8
	// ForgottenTopicsData in an incremental fetch request, the partitions to remove.
	ForgottenTopicsData []uint8
	// RackID of the consumer making this request..
	RackID uint8
}

func (r *FetchRequest) Init(buf *bytes.Buffer) error {
	err := binary.Read(buf, binary.BigEndian, &r.MaxWaitMs)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.MinBytes)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.MaxBytes)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.IsolationLevel)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.SessionID)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.SessionEpoch)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.TopicsLength)
	if err != nil {
		return err
	}

	arrayLength := r.TopicsLength - 1
	topics := make([]FetchTopicRequest, 0, arrayLength)
	for range arrayLength {
		var topicReq FetchTopicRequest
		err := topicReq.Init(buf)
		if err != nil {
			return err
		}
		topics = append(topics, topicReq)
	}
	r.Topics = topics

	err = binary.Read(buf, binary.BigEndian, &r.ForgottenTopicsDataLength)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.RackID)
	if err != nil {
		return err
	}

	return nil
}

type FetchTopicRequest struct {
	//TopicID is the unique topic ID, encoded as an 16-byte UUID.
	TopicID uuid.UUID
	// PartitionsLength is the length of the partition array + 1, encoded as an unsigned varint.
	PartitionsLength uint8
	// Partitions is an array of partition.
	Partitions []FetchPartitionRequest
}

func (r *FetchTopicRequest) Init(buf *bytes.Buffer) error {
	err := binary.Read(buf, binary.BigEndian, &r.TopicID)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.PartitionsLength)
	if err != nil {
		return err
	}

	partitionsLength := r.PartitionsLength - 1
	partitions := make([]FetchPartitionRequest, 0, partitionsLength)
	for range partitionsLength {
		var partitionReq FetchPartitionRequest
		err := partitionReq.Init(buf)
		if err != nil {
			return err
		}
		partitions = append(partitions, partitionReq)
	}
	r.Partitions = partitions

	return nil
}



type FetchPartitionRequest struct {
	// PartitionID is a 4-byte big-endian integer representing the index of this partition.
	PartitionID int32
	// LeaderID is a 4-byte big-endian integer representing the ID of the leader for this partition.
	LeaderID int32
	// CurrentLeaderEpoch is the current leader epoch of the partition, encoded as an 4-byte big-endian integer.
	CurrentLeaderEpoch int32
	// FetchOffset is the message offset, encoded as an 8-byte big-endian integer.
	FetchOffset int64
	// LastFetchedEpoch is the epoch of the last fetched record or -1 if there is none, encoded as an 4-byte big-endian integer.
	LastFetchedEpoch int32
	// LogStartOffset is the earliest available offset of the follower replica. The field is only used when the request is sent by the follower, encoded as an 8-byte big-endian integer.
	LogStartOffset int64
	// PartitionMaxBytes is the maximum bytes to fetch from this partition, encoded as an 4-byte big-endian integer.
	PartitionMaxBytes int32
}

func (r *FetchPartitionRequest) Init(buf *bytes.Buffer) error {
	err := binary.Read(buf, binary.BigEndian, &r.PartitionID)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.LeaderID)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.CurrentLeaderEpoch)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.FetchOffset)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.LastFetchedEpoch)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.LogStartOffset)
	if err != nil {
		return err
	}

	err = binary.Read(buf, binary.BigEndian, &r.PartitionMaxBytes)
	if err != nil {
		return err
	}

	return nil
}


type FetchResponse struct {
	// ThrottleTimeMs is the duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota.
	ThrottleTimeMs int32
	// ErrorCode is a 2-byte big-endian integer representing the error code for this partition.
	ErrorCode uint16
	// SessionID is the fetch session ID, encoded as an 4-byte big-endian integer.
	SessionID int32
	// Responses is the response topics.
	Topics []FetchTopicResponse
	// TagBuffer is tagged fields.
	TagBuffer uint8
}

func (r FetchResponse) ToBytes() []byte {
	buf := new(bytes.Buffer)

	binary.Write(buf, binary.BigEndian, r.ThrottleTimeMs)
	binary.Write(buf, binary.BigEndian, r.ErrorCode)
	binary.Write(buf, binary.BigEndian, r.SessionID)

	binary.Write(buf, binary.BigEndian, uint8(len(r.Topics)+1))
	for _, topic := range r.Topics {
		buf.Write(topic.ToBytes())
	}

	binary.Write(buf, binary.BigEndian, r.TagBuffer)

	return buf.Bytes()
}

type FetchTopicResponse struct {
	//TopicID is the unique topic ID, encoded as an 16-byte UUID.
	TopicID uuid.UUID
	// Partitions is an array of partition.
	Partitions []FetchPartitionResponse
}

func (r FetchTopicResponse) ToBytes() []byte {
	buf := new(bytes.Buffer)

	binary.Write(buf, binary.BigEndian, r.TopicID)

	binary.Write(buf, binary.BigEndian, uint8(len(r.Partitions)+1))
	for _, topic := range r.Partitions {
		buf.Write(topic.ToBytes())
	}

	return buf.Bytes()
}

type FetchPartitionResponse struct {
	// PartitionIndex is a 4-byte big-endian integer representing the index of this partition.
	PartitionIndex uint32
	// ErrorCode is a 2-byte big-endian integer representing the error code for this partition.
	ErrorCode int16
	// HighWatermark is the current high water mark, encoded as an 8-byte big-endian integer.
	HighWatermark int64
	// LastStableOffset is the last stable offset (or LSO) of the partition, encoded as an 8-byte big-endian integer.
	LastStableOffset int64
	// LogStartOffset is the current log start offset, encoded as an 8-byte big-endian integer.
	LogStartOffset int64
	// AbortedTransactions is the aborted transactions.
	AbortedTransactions []FetchAbortedTransactionsResponse
	// PreferredReadReplica is the preferred read replica for the consumer to use on its next fetch request, encoded as an 4-byte big-endian integer.
	PreferredReadReplica int32
	// Records is the record data, encoded as an 8-byte big-endian integer.
	RecordBatches FetchRecordBatchesResponse
}

func (r FetchPartitionResponse) ToBytes() []byte {
	buf := new(bytes.Buffer)

	binary.Write(buf, binary.BigEndian, r.PartitionIndex)
	binary.Write(buf, binary.BigEndian, r.ErrorCode)
	binary.Write(buf, binary.BigEndian, r.HighWatermark)
	binary.Write(buf, binary.BigEndian, r.LastStableOffset)
	binary.Write(buf, binary.BigEndian, r.LogStartOffset)
	
	binary.Write(buf, binary.BigEndian, uint8(len(r.AbortedTransactions)))
	for _, abortedTransaction := range r.AbortedTransactions {
		buf.Write(abortedTransaction.ToBytes())
	}
	
	binary.Write(buf, binary.BigEndian, r.PreferredReadReplica)
	buf.Write(r.RecordBatches.ToBytes())

	return buf.Bytes()
}

type FetchAbortedTransactionsResponse struct {
	// ProducerID is the producer id associated with the aborted transaction, encoded as an 8-byte big-endian integer.
	ProducerID int64
	// FirstOffset is the first offset in the aborted transaction, encoded as an 8-byte big-endian integer.
	FirstOffset int64
}

func (r FetchAbortedTransactionsResponse) ToBytes() []byte {
	buf := new(bytes.Buffer)

	binary.Write(buf, binary.BigEndian, r.ProducerID)
	binary.Write(buf, binary.BigEndian, r.FirstOffset)

	return buf.Bytes()
}


type FetchRecordBatchesResponse struct {
	// Size is the size, encoded as an 8-byte big-endian integer.
	Size int64
}

func (r FetchRecordBatchesResponse) ToBytes() []byte {
	buf := new(bytes.Buffer)

	binary.Write(buf, binary.BigEndian, r.Size)

	return buf.Bytes()
}

func FetchHandler(srv any, ctx context.Context, buf []byte) ([]byte, error) {
	reqBuf := bytes.NewBuffer(buf)
	var kafkaHeaderRequest handlers.KafkaHeaderRequest
	err := kafkaHeaderRequest.Init(reqBuf)
	if err != nil {
		return nil, fmt.Errorf("failed to parse kafka header request: %v", err)
	}
	headerResp := handlers.NewKafkaHeaderResponseV1(kafkaHeaderRequest.CorrelationID)

	var in FetchRequest
	err = in.Init(reqBuf)
	if err != nil {
		return nil, fmt.Errorf("failed to parse fetch request: %v", err)
	}

	resp, err := srv.(FetchI).Fetch(ctx, &in)
	if err != nil {
		return nil, err
	}

	out := append(headerResp.ToBytes(), resp.ToBytes()...)

	return out, nil
}