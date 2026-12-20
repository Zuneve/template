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

// RetryConfig is a retry policy with exponential backoff: the pause before
// retry n is BackoffInitial * BackoffMultiplier^n, capped at BackoffMax, with
// a random spread of ±BackoffJitter.
type RetryConfig struct {
	MaxAttempts       int
	BackoffInitial    time.Duration
	BackoffMax        time.Duration
	BackoffMultiplier float64
	BackoffJitter     float64
}

// BreakerConfig holds the circuit breaker thresholds of the Push Service client.
type BreakerConfig struct {
	// Failures is the number of failures in a row that opens the breaker.
	Failures int
	// OpenTimeout is how long it stays open before probing.
	OpenTimeout time.Duration
	// HalfOpenSuccesses is the number of probes, and of successes that close it.
	HalfOpenSuccesses int
}

type PushConfig struct {
	// Transport is PushTransportGRPC (default) or PushTransportHTTP.
	Transport string
	URL       string
	GRPCAddr  string
	// RequestTimeout bounds one attempt of a call.
	RequestTimeout time.Duration
	// TaskBudget bounds a whole task: every attempt and every pause between
	// them. A worker is never busy with one task for longer than this.
	TaskBudget     time.Duration
	Retry          RetryConfig
	RateLimitRPS   float64
	RateLimitBurst int
	Breaker        BreakerConfig
}

// CacheConfig describes the in-memory trip cache.
type CacheConfig struct {
	Shards          int
	TTL             time.Duration
	MaxEntries      int
	CleanupInterval time.Duration
}

// BrokerConfig describes the Kafka-compatible broker: where it is, which
// topics the service writes to and reads from, and the consumer group.
type BrokerConfig struct {
	Brokers          []string
	EventsTopic      string
	CommandsTopic    string
	CommandsDLQTopic string
	ConsumerGroup    string
	// EventsRetry is the retry policy of publishing to EventsTopic, and
	// EventsPublishBudget bounds the whole publish with all its attempts.
	EventsRetry         RetryConfig
	EventsPublishBudget time.Duration
}

type Config struct {
	HTTP            HTTPConfig
	GRPC            GRPCConfig
	Database        DatabaseConfig
	Positions       PositionsConfig
	Push            PushConfig
	Broker          BrokerConfig
	Cache           CacheConfig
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
			TaskBudget:     l.optionalDuration("PUSH_TASK_BUDGET", 3*time.Second),
			Retry: RetryConfig{
				MaxAttempts:       l.int("PUSH_RETRY_MAX_ATTEMPTS"),
				BackoffInitial:    l.duration("PUSH_BACKOFF_INITIAL"),
				BackoffMax:        l.duration("PUSH_BACKOFF_MAX"),
				BackoffMultiplier: l.float("PUSH_BACKOFF_MULTIPLIER"),
				BackoffJitter:     l.float("PUSH_BACKOFF_JITTER"),
			},
			RateLimitRPS:   l.float("PUSH_RATE_LIMIT_RPS"),
			RateLimitBurst: l.int("PUSH_RATE_LIMIT_BURST"),
			Breaker: BreakerConfig{
				Failures:          l.optionalInt("PUSH_BREAKER_FAILURES", 5),
				OpenTimeout:       l.optionalDuration("PUSH_BREAKER_OPEN_TIMEOUT", 10*time.Second),
				HalfOpenSuccesses: l.optionalInt("PUSH_BREAKER_HALF_OPEN_SUCCESSES", 2),
			},
		},
		Broker: BrokerConfig{
			Brokers:          l.list("BROKER_BROKERS"),
			EventsTopic:      l.string("TRIP_EVENTS_TOPIC"),
			CommandsTopic:    l.string("TRIP_COMMANDS_TOPIC"),
			CommandsDLQTopic: l.string("TRIP_COMMANDS_DLQ_TOPIC"),
			ConsumerGroup:    l.string("CONSUMER_GROUP"),
			EventsRetry: RetryConfig{
				MaxAttempts:       l.optionalInt("EVENTS_RETRY_MAX_ATTEMPTS", 3),
				BackoffInitial:    l.optionalDuration("EVENTS_BACKOFF_INITIAL", 50*time.Millisecond),
				BackoffMax:        l.optionalDuration("EVENTS_BACKOFF_MAX", 500*time.Millisecond),
				BackoffMultiplier: l.optionalFloat("EVENTS_BACKOFF_MULTIPLIER", 2),
				BackoffJitter:     l.optionalFloat("EVENTS_BACKOFF_JITTER", 0.2),
			},
			EventsPublishBudget: l.optionalDuration("EVENTS_PUBLISH_BUDGET", 2*time.Second),
		},
		Cache: CacheConfig{
			Shards:          l.int("CACHE_SHARDS"),
			TTL:             l.duration("CACHE_TTL"),
			MaxEntries:      l.int("CACHE_MAX_ENTRIES"),
			CleanupInterval: l.optionalDuration("CACHE_CLEANUP_INTERVAL", 10*time.Second),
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
	validateResilience(l, cfg)
	if cfg.ShutdownTimeout <= 0 {
		l.fail(fmt.Errorf("SHUTDOWN_TIMEOUT must be positive"))
	}

	if err := l.err(); err != nil {
		return Config{}, fmt.Errorf("load config: %w", err)
	}
	return cfg, nil
}

// validateResilience checks the settings of retries, the rate limiter, the
// circuit breaker and the cache.
func validateResilience(l *loader, cfg Config) {
	if cfg.Push.TaskBudget < cfg.Push.RequestTimeout {
		l.fail(fmt.Errorf("PUSH_TASK_BUDGET (%s) must not be below PUSH_REQUEST_TIMEOUT (%s)", cfg.Push.TaskBudget, cfg.Push.RequestTimeout))
	}
	checkRetry(l, "PUSH", cfg.Push.Retry)
	if cfg.Push.RateLimitRPS <= 0 {
		l.fail(fmt.Errorf("PUSH_RATE_LIMIT_RPS must be positive"))
	}
	if cfg.Push.RateLimitBurst < 1 {
		l.fail(fmt.Errorf("PUSH_RATE_LIMIT_BURST must be at least 1"))
	}
	if cfg.Push.Breaker.Failures < 1 {
		l.fail(fmt.Errorf("PUSH_BREAKER_FAILURES must be at least 1"))
	}
	if cfg.Push.Breaker.OpenTimeout <= 0 {
		l.fail(fmt.Errorf("PUSH_BREAKER_OPEN_TIMEOUT must be positive"))
	}
	if cfg.Push.Breaker.HalfOpenSuccesses < 1 {
		l.fail(fmt.Errorf("PUSH_BREAKER_HALF_OPEN_SUCCESSES must be at least 1"))
	}
	checkRetry(l, "EVENTS", cfg.Broker.EventsRetry)
	if cfg.Broker.EventsPublishBudget <= 0 {
		l.fail(fmt.Errorf("EVENTS_PUBLISH_BUDGET must be positive"))
	}
	if cfg.Cache.Shards < 1 {
		l.fail(fmt.Errorf("CACHE_SHARDS must be at least 1"))
	}
	if cfg.Cache.TTL <= 0 {
		l.fail(fmt.Errorf("CACHE_TTL must be positive"))
	}
	if cfg.Cache.MaxEntries < cfg.Cache.Shards {
		l.fail(fmt.Errorf("CACHE_MAX_ENTRIES must be at least CACHE_SHARDS: every shard holds at least one entry"))
	}
	if cfg.Cache.CleanupInterval <= 0 {
		l.fail(fmt.Errorf("CACHE_CLEANUP_INTERVAL must be positive"))
	}
}

// checkRetry reports a retry policy that cannot work; prefix is the start of
// the variable names, PUSH or EVENTS.
func checkRetry(l *loader, prefix string, r RetryConfig) {
	if r.MaxAttempts < 1 {
		l.fail(fmt.Errorf("%s_RETRY_MAX_ATTEMPTS must be at least 1", prefix))
	}
	if r.BackoffInitial <= 0 {
		l.fail(fmt.Errorf("%s_BACKOFF_INITIAL must be positive", prefix))
	}
	if r.BackoffMax < r.BackoffInitial {
		l.fail(fmt.Errorf("%s_BACKOFF_MAX must not be below %s_BACKOFF_INITIAL", prefix, prefix))
	}
	if r.BackoffMultiplier < 1 {
		l.fail(fmt.Errorf("%s_BACKOFF_MULTIPLIER must be at least 1", prefix))
	}
	if r.BackoffJitter < 0 || r.BackoffJitter > 1 {
		l.fail(fmt.Errorf("%s_BACKOFF_JITTER must be between 0 and 1", prefix))
	}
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

// optionalDuration, optionalInt and optionalFloat read variables that may be
// absent: they have a default. A value that is present must still be valid.
func (l *loader) optionalDuration(key string, def time.Duration) time.Duration {
	if os.Getenv(key) == "" {
		return def
	}
	return l.duration(key)
}

func (l *loader) optionalInt(key string, def int) int {
	if os.Getenv(key) == "" {
		return def
	}
	return l.int(key)
}

func (l *loader) optionalFloat(key string, def float64) float64 {
	if os.Getenv(key) == "" {
		return def
	}
	return l.float(key)
}

func (l *loader) float(key string) float64 {
	v := l.string(key)
	if v == "" {
		return 0
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		l.fail(fmt.Errorf("%s: invalid number %q: %w", key, v, err))
		return 0
	}
	return f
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
