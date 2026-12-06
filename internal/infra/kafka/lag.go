package kafka

import (
	"context"
	"errors"
	"fmt"

	kafkago "github.com/segmentio/kafka-go"
)

// LagReader reports how far a consumer group is behind a topic.
type LagReader struct {
	client    *kafkago.Client
	transport *kafkago.Transport
	topic     string
	groupID   string
}

func NewLagReader(brokers []string, topic, groupID string) *LagReader {
	transport := &kafkago.Transport{}
	return &LagReader{
		client:    &kafkago.Client{Addr: kafkago.TCP(brokers...), Transport: transport},
		transport: transport,
		topic:     topic,
		groupID:   groupID,
	}
}

// Close drops the connections of the reader.
func (r *LagReader) Close() {
	r.transport.CloseIdleConnections()
}

// Lag is the number of messages in all partitions of the topic that the group
// has not committed yet: the end offset minus the committed offset, summed. A
// partition the group has never committed counts from its first offset.
func (r *LagReader) Lag(ctx context.Context) (int64, error) {
	meta, err := r.client.Metadata(ctx, &kafkago.MetadataRequest{Topics: []string{r.topic}})
	if err != nil {
		return 0, fmt.Errorf("read metadata: %w", err)
	}
	if len(meta.Topics) == 0 {
		return 0, errors.New("topic not found: " + r.topic)
	}
	if err := meta.Topics[0].Error; err != nil {
		return 0, fmt.Errorf("topic %s: %w", r.topic, err)
	}

	partitions := make([]int, 0, len(meta.Topics[0].Partitions))
	requests := make([]kafkago.OffsetRequest, 0, len(meta.Topics[0].Partitions)*2)
	for _, p := range meta.Topics[0].Partitions {
		partitions = append(partitions, p.ID)
		requests = append(requests, kafkago.FirstOffsetOf(p.ID), kafkago.LastOffsetOf(p.ID))
	}

	committed, err := r.client.OffsetFetch(ctx, &kafkago.OffsetFetchRequest{
		GroupID: r.groupID,
		Topics:  map[string][]int{r.topic: partitions},
	})
	if err != nil {
		return 0, fmt.Errorf("fetch committed offsets: %w", err)
	}
	if committed.Error != nil {
		return 0, fmt.Errorf("fetch committed offsets: %w", committed.Error)
	}

	ends, err := r.client.ListOffsets(ctx, &kafkago.ListOffsetsRequest{
		Topics: map[string][]kafkago.OffsetRequest{r.topic: requests},
	})
	if err != nil {
		return 0, fmt.Errorf("list end offsets: %w", err)
	}

	commits := map[int]int64{}
	for _, p := range committed.Topics[r.topic] {
		commits[p.Partition] = p.CommittedOffset
	}

	var lag int64
	for _, p := range ends.Topics[r.topic] {
		if p.Error != nil {
			return 0, fmt.Errorf("partition %d offsets: %w", p.Partition, p.Error)
		}
		from := p.FirstOffset
		if c, ok := commits[p.Partition]; ok && c >= 0 {
			from = c
		}
		if p.LastOffset > from {
			lag += p.LastOffset - from
		}
	}
	return lag, nil
}
