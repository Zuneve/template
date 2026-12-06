package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type HTTPConfig struct {
	Addr string
}

type DatabaseConfig struct {
	URL             string
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	ConnectTimeout  time.Duration
	QueryTimeout    time.Duration
}

// PositionsConfig drives the stale-trip polling: how often the scanner looks,
// how long a trip may stay silent, and the size of the queue and worker pool
// between the scanner and the Push Service.
type PositionsConfig struct {
	CheckInterval time.Duration
	StaleAfter    time.Duration
	Workers       int
	QueueSize     int
}

type GRPCConfig struct {
	Addr string
}

// Push transports: how the service reaches the Push Service.
const (
	PushTransportGRPC = "grpc"
	PushTransportHTTP = "http"
)

type PushConfig struct {
	// Transport is PushTransportGRPC (default) or PushTransportHTTP.
	Transport      string
	URL            string
	GRPCAddr       string
	RequestTimeout time.Duration
}

// BrokerConfig describes the Kafka-compatible broker: where it is, which
// topics the service writes to and reads from, and the consumer group.
type BrokerConfig struct {
	Brokers          []string
	EventsTopic      string
	CommandsTopic    string
	CommandsDLQTopic string
	ConsumerGroup    string
}

type Config struct {
	HTTP            HTTPConfig
	GRPC            GRPCConfig
	Database        DatabaseConfig
	Positions       PositionsConfig
	Push            PushConfig
	Broker          BrokerConfig
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
}

// Load reads the service configuration from the environment. Every field is
// required: a missing or malformed variable fails the load with all problems
// listed at once, instead of falling back to a zero value.
func Load() (Config, error) {
	l := &loader{}

	cfg := Config{
		HTTP: HTTPConfig{
			Addr: l.string("HTTP_ADDR"),
		},
		GRPC: GRPCConfig{
			Addr: l.string("GRPC_ADDR"),
		},
		Database: DatabaseConfig{
			URL:             l.string("DATABASE_URL"),
			MaxConns:        l.int32("DATABASE_MAX_CONNS"),
			MinConns:        l.int32("DATABASE_MIN_CONNS"),
			MaxConnLifetime: l.duration("DATABASE_MAX_CONN_LIFETIME"),
			ConnectTimeout:  l.duration("DATABASE_CONNECT_TIMEOUT"),
			QueryTimeout:    l.duration("DATABASE_QUERY_TIMEOUT"),
		},
		Positions: PositionsConfig{
			CheckInterval: l.duration("POSITION_CHECK_INTERVAL"),
			StaleAfter:    l.duration("POSITION_STALE_AFTER"),
			Workers:       l.int("POSITION_WORKERS"),
			QueueSize:     l.int("POSITION_QUEUE_SIZE"),
		},
		Push: PushConfig{
			Transport:      l.optionalString("PUSH_TRANSPORT", PushTransportGRPC),
			URL:            l.string("PUSH_HTTP_URL"),
			GRPCAddr:       l.string("PUSH_GRPC_ADDR"),
			RequestTimeout: l.duration("PUSH_REQUEST_TIMEOUT"),
		},
		Broker: BrokerConfig{
			Brokers:          l.list("BROKER_BROKERS"),
			EventsTopic:      l.string("TRIP_EVENTS_TOPIC"),
			CommandsTopic:    l.string("TRIP_COMMANDS_TOPIC"),
			CommandsDLQTopic: l.string("TRIP_COMMANDS_DLQ_TOPIC"),
			ConsumerGroup:    l.string("CONSUMER_GROUP"),
		},
		LogLevel:        l.logLevel("LOG_LEVEL"),
		ShutdownTimeout: l.duration("SHUTDOWN_TIMEOUT"),
	}
	if cfg.Database.MaxConns <= 0 {
		l.fail(fmt.Errorf("DATABASE_MAX_CONNS must be positive"))
	}
	if cfg.Database.MinConns < 0 || cfg.Database.MinConns > cfg.Database.MaxConns {
		l.fail(fmt.Errorf("DATABASE_MIN_CONNS must be between 0 and DATABASE_MAX_CONNS"))
	}
	if cfg.Database.MaxConnLifetime <= 0 {
		l.fail(fmt.Errorf("DATABASE_MAX_CONN_LIFETIME must be positive"))
	}
	if cfg.Database.ConnectTimeout <= 0 {
		l.fail(fmt.Errorf("DATABASE_CONNECT_TIMEOUT must be positive"))
	}
	if cfg.Database.QueryTimeout <= 0 {
		l.fail(fmt.Errorf("DATABASE_QUERY_TIMEOUT must be positive"))
	}
	if cfg.Positions.CheckInterval <= 0 {
		l.fail(fmt.Errorf("POSITION_CHECK_INTERVAL must be positive"))
	}
	if cfg.Positions.StaleAfter <= 0 {
		l.fail(fmt.Errorf("POSITION_STALE_AFTER must be positive"))
	}
	if cfg.Positions.Workers <= 0 {
		l.fail(fmt.Errorf("POSITION_WORKERS must be positive"))
	}
	if cfg.Positions.QueueSize <= 0 {
		l.fail(fmt.Errorf("POSITION_QUEUE_SIZE must be positive"))
	}
	if cfg.Push.URL != "" {
		if u, err := url.Parse(cfg.Push.URL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			l.fail(fmt.Errorf("PUSH_HTTP_URL must be an absolute http(s) URL, got %q", cfg.Push.URL))
		}
	}
	if cfg.Push.Transport != PushTransportGRPC && cfg.Push.Transport != PushTransportHTTP {
		l.fail(fmt.Errorf("PUSH_TRANSPORT must be %q or %q, got %q", PushTransportGRPC, PushTransportHTTP, cfg.Push.Transport))
	}
	if cfg.Push.RequestTimeout <= 0 {
		l.fail(fmt.Errorf("PUSH_REQUEST_TIMEOUT must be positive"))
	}
	if cfg.ShutdownTimeout <= 0 {
		l.fail(fmt.Errorf("SHUTDOWN_TIMEOUT must be positive"))
	}

	if err := l.err(); err != nil {
		return Config{}, fmt.Errorf("load config: %w", err)
	}
	return cfg, nil
}

type loader struct {
	errs []error
}

func (l *loader) fail(err error) {
	l.errs = append(l.errs, err)
}

func (l *loader) err() error {
	return errors.Join(l.errs...)
}

func (l *loader) string(key string) string {
	v := os.Getenv(key)
	if v == "" {
		l.fail(fmt.Errorf("%s is required", key))
	}
	return v
}

// optionalString is the one variable that may be absent: it has a default.
func (l *loader) optionalString(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// list reads a comma-separated variable, trimming blanks and dropping empty items.
func (l *loader) list(key string) []string {
	v := l.string(key)
	var items []string
	for _, item := range strings.Split(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}
	return items
}

func (l *loader) duration(key string) time.Duration {
	v := l.string(key)
	if v == "" {
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		l.fail(fmt.Errorf("%s: invalid duration %q: %w", key, v, err))
		return 0
	}
	return d
}

func (l *loader) int(key string) int {
	v := l.string(key)
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		l.fail(fmt.Errorf("%s: invalid integer %q: %w", key, v, err))
		return 0
	}
	return n
}

func (l *loader) int32(key string) int32 {
	v := l.string(key)
	if v == "" {
		return 0
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil {
		l.fail(fmt.Errorf("%s: invalid integer %q: %w", key, v, err))
		return 0
	}
	return int32(n)
}

func (l *loader) logLevel(key string) slog.Level {
	v := l.string(key)
	if v == "" {
		return slog.LevelInfo
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(v)); err != nil {
		l.fail(fmt.Errorf("%s: invalid log level %q: %w", key, v, err))
		return slog.LevelInfo
	}
	return level
}
