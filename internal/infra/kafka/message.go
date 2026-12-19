// Package kafka is the broker client: a producer, a consumer group consumer
// with manual commits and a lag reader. It is the only package that imports
// the Kafka library; the rest of the service sees the types declared here.
package kafka

import (
	"time"

	"go.opentelemetry.io/otel/propagation"
)

// Header is one record header. A record may carry several headers with the
// same key, so headers are a list and not a map: a message that is passed on
// (to the DLQ, for one) must keep all of them.
type Header struct {
	Key   string
	Value []byte
}

// NewHeader builds a header from a string value.
func NewHeader(key, value string) Header {
	return Header{Key: key, Value: []byte(value)}
}

// Message is a record as the service sees it.
type Message struct {
	Topic     string
	Partition int
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
	Time      time.Time
}

// Header returns the value of the first header with the given key.
func (m Message) Header(key string) (string, bool) {
	return headerValue(m.Headers, key)
}

func headerValue(headers []Header, key string) (string, bool) {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value), true
		}
	}
	return "", false
}

// headerCarrier lets a trace propagator read and write record headers. Set
// replaces the first header with the key and appends one if there is none.
type headerCarrier struct {
	headers *[]Header
}

var _ propagation.TextMapCarrier = headerCarrier{}

func (c headerCarrier) Get(key string) string {
	v, _ := headerValue(*c.headers, key)
	return v
}

func (c headerCarrier) Set(key, value string) {
	for i, h := range *c.headers {
		if h.Key == key {
			(*c.headers)[i].Value = []byte(value)
			return
		}
	}
	*c.headers = append(*c.headers, NewHeader(key, value))
}

func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(*c.headers))
	for _, h := range *c.headers {
		keys = append(keys, h.Key)
	}
	return keys
}
