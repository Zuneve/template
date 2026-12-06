// Package kafka is the broker client: a producer, a consumer group reader with
// manual commits and a lag reader. It is the only package that imports the
// Kafka library; the rest of the service sees the types declared here.
package kafka

import "time"

// Message is a record as the service sees it. Headers is a map: the service
// never relies on duplicate header keys.
type Message struct {
	Topic     string
	Partition int
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   map[string]string
	Time      time.Time
}
