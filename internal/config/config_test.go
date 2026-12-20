package config_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Zuneve/template/internal/config"
)

const (
	keyCheckInterval = "POSITION_CHECK_INTERVAL"
	keyStaleAfter    = "POSITION_STALE_AFTER"
	keyWorkers       = "POSITION_WORKERS"
	keyQueueSize     = "POSITION_QUEUE_SIZE"
	keyPushURL       = "PUSH_HTTP_URL"
	keyPushTimeout   = "PUSH_REQUEST_TIMEOUT"
	keyPushGRPCAddr  = "PUSH_GRPC_ADDR"
	keyGRPCAddr      = "GRPC_ADDR"
	keyBrokers       = "BROKER_BROKERS"
	keyEventsTopic   = "TRIP_EVENTS_TOPIC"
	keyCommandsTopic = "TRIP_COMMANDS_TOPIC"
	keyDLQTopic      = "TRIP_COMMANDS_DLQ_TOPIC"
	keyGroup         = "CONSUMER_GROUP"

	keyPushTaskBudget         = "PUSH_TASK_BUDGET"
	keyPushRetryMaxAttempts   = "PUSH_RETRY_MAX_ATTEMPTS"
	keyPushBackoffMax         = "PUSH_BACKOFF_MAX"
	keyPushBackoffMultiplier  = "PUSH_BACKOFF_MULTIPLIER"
	keyPushBackoffJitter      = "PUSH_BACKOFF_JITTER"
	keyPushRateLimitRps       = "PUSH_RATE_LIMIT_RPS"
	keyPushRateLimitBurst     = "PUSH_RATE_LIMIT_BURST"
	keyPushBreakerFailures    = "PUSH_BREAKER_FAILURES"
	keyEventsRetryMaxAttempts = "EVENTS_RETRY_MAX_ATTEMPTS"
	keyEventsPublishBudget    = "EVENTS_PUBLISH_BUDGET"
	keyCacheShards            = "CACHE_SHARDS"
	keyCacheTtl               = "CACHE_TTL"
	keyCacheMaxEntries        = "CACHE_MAX_ENTRIES"
)

const tenSeconds = "10s"

func validEnv() map[string]string {
	return map[string]string{
		"HTTP_ADDR":                  ":8080",
		"LOG_LEVEL":                  "info",
		"SHUTDOWN_TIMEOUT":           tenSeconds,
		"DATABASE_URL":               "postgres://localhost:5432/db",
		"DATABASE_MAX_CONNS":         "10",
		"DATABASE_MIN_CONNS":         "2",
		"DATABASE_MAX_CONN_LIFETIME": "30m",
		"DATABASE_CONNECT_TIMEOUT":   "5s",
		"DATABASE_QUERY_TIMEOUT":     "3s",
		keyCheckInterval:             "30s",
		keyStaleAfter:                "60s",
		keyWorkers:                   "4",
		keyQueueSize:                 "100",
		keyPushURL:                   "http://localhost:8090",
		keyPushTimeout:               "1s",
		keyPushGRPCAddr:              "localhost:9090",
		keyGRPCAddr:                  ":9091",
		keyBrokers:                   "localhost:9092",
		keyEventsTopic:               "trip.events.v1",
		keyCommandsTopic:             "trip.commands.v1",
		keyDLQTopic:                  "trip.commands.v1.dlq",
		keyGroup:                     "trip-service",

		keyPushTaskBudget:                  "3s",
		keyPushRetryMaxAttempts:            "3",
		"PUSH_BACKOFF_INITIAL":             "100ms",
		keyPushBackoffMax:                  "2s",
		keyPushBackoffMultiplier:           "2.0",
		keyPushBackoffJitter:               "0.2",
		keyPushRateLimitRps:                "20",
		keyPushRateLimitBurst:              "10",
		keyPushBreakerFailures:             "5",
		"PUSH_BREAKER_OPEN_TIMEOUT":        tenSeconds,
		"PUSH_BREAKER_HALF_OPEN_SUCCESSES": "2",
		keyEventsRetryMaxAttempts:          "3",
		"EVENTS_BACKOFF_INITIAL":           "50ms",
		"EVENTS_BACKOFF_MAX":               "500ms",
		"EVENTS_BACKOFF_MULTIPLIER":        "2.0",
		"EVENTS_BACKOFF_JITTER":            "0.2",
		keyEventsPublishBudget:             "2s",
		keyCacheShards:                     "16",
		keyCacheTtl:                        "30s",
		keyCacheMaxEntries:                 "10000",
		"CACHE_CLEANUP_INTERVAL":           tenSeconds,
	}
}

func load(t *testing.T, override map[string]string) (config.Config, error) {
	t.Helper()

	env := validEnv()
	for k, v := range override {
		env[k] = v
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
	return config.Load()
}

func TestLoad_Valid(t *testing.T) {
	cfg, err := load(t, nil)

	require.NoError(t, err)
	require.Equal(t, config.PositionsConfig{
		CheckInterval: 30 * time.Second,
		StaleAfter:    time.Minute,
		Workers:       4,
		QueueSize:     100,
	}, cfg.Positions)
	require.Equal(t, config.PushConfig{
		URL:            "http://localhost:8090",
		GRPCAddr:       "localhost:9090",
		Transport:      config.PushTransportGRPC,
		RequestTimeout: time.Second,
		TaskBudget:     3 * time.Second,
		Retry: config.RetryConfig{
			MaxAttempts: 3, BackoffInitial: 100 * time.Millisecond, BackoffMax: 2 * time.Second,
			BackoffMultiplier: 2, BackoffJitter: 0.2,
		},
		RateLimitRPS:   20,
		RateLimitBurst: 10,
		Breaker:        config.BreakerConfig{Failures: 5, OpenTimeout: 10 * time.Second, HalfOpenSuccesses: 2},
	}, cfg.Push)
}

func TestLoad_Lab4Settings(t *testing.T) {
	cfg, err := load(t, map[string]string{keyBrokers: " a:1, b:2 ,,"})

	require.NoError(t, err)
	require.Equal(t, ":9091", cfg.GRPC.Addr)
	require.Equal(t, config.BrokerConfig{
		Brokers:          []string{"a:1", "b:2"},
		EventsTopic:      "trip.events.v1",
		CommandsTopic:    "trip.commands.v1",
		CommandsDLQTopic: "trip.commands.v1.dlq",
		ConsumerGroup:    "trip-service",
		EventsRetry: config.RetryConfig{
			MaxAttempts: 3, BackoffInitial: 50 * time.Millisecond, BackoffMax: 500 * time.Millisecond,
			BackoffMultiplier: 2, BackoffJitter: 0.2,
		},
		EventsPublishBudget: 2 * time.Second,
	}, cfg.Broker)
}

func TestLoad_MissingLab4Settings(t *testing.T) {
	for _, key := range []string{
		keyGRPCAddr, keyPushGRPCAddr, keyBrokers, keyEventsTopic, keyCommandsTopic, keyDLQTopic, keyGroup,
	} {
		t.Run(key, func(t *testing.T) {
			_, err := load(t, map[string]string{key: ""})
			require.ErrorContains(t, err, key+" is required")
		})
	}
}

func TestLoad_InvalidLab3Settings(t *testing.T) {
	tests := []struct {
		name     string
		override map[string]string
		wantErr  string
	}{
		{"missing check interval", map[string]string{keyCheckInterval: ""}, "POSITION_CHECK_INTERVAL is required"},
		{"zero check interval", map[string]string{keyCheckInterval: "0s"}, "POSITION_CHECK_INTERVAL must be positive"},
		{"negative stale after", map[string]string{keyStaleAfter: "-1m"}, "POSITION_STALE_AFTER must be positive"},
		{"bad duration", map[string]string{keyStaleAfter: "soon"}, "POSITION_STALE_AFTER: invalid duration"},
		{"zero workers", map[string]string{keyWorkers: "0"}, "POSITION_WORKERS must be positive"},
		{"workers not a number", map[string]string{keyWorkers: "many"}, "POSITION_WORKERS: invalid integer"},
		{"zero queue", map[string]string{keyQueueSize: "0"}, "POSITION_QUEUE_SIZE must be positive"},
		{"missing push url", map[string]string{keyPushURL: ""}, "PUSH_HTTP_URL is required"},
		{"push url without scheme", map[string]string{keyPushURL: "localhost:8090"}, "PUSH_HTTP_URL must be an absolute http(s) URL"},
		{"push url with other scheme", map[string]string{keyPushURL: "ftp://localhost"}, "PUSH_HTTP_URL must be an absolute http(s) URL"},
		{"zero push timeout", map[string]string{keyPushTimeout: "0s"}, "PUSH_REQUEST_TIMEOUT must be positive"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := load(t, tt.override)

			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestLoad_ReportsAllProblemsAtOnce(t *testing.T) {
	_, err := load(t, map[string]string{keyWorkers: "0", keyQueueSize: "0"})

	require.ErrorContains(t, err, "POSITION_WORKERS must be positive")
	require.ErrorContains(t, err, "POSITION_QUEUE_SIZE must be positive")
}

func TestLoad_PushTransport(t *testing.T) {
	t.Run("http is accepted", func(t *testing.T) {
		cfg, err := load(t, map[string]string{"PUSH_TRANSPORT": "http"})

		require.NoError(t, err)
		require.Equal(t, config.PushTransportHTTP, cfg.Push.Transport)
	})

	t.Run("unknown value is rejected", func(t *testing.T) {
		_, err := load(t, map[string]string{"PUSH_TRANSPORT": "carrier-pigeon"})

		require.ErrorContains(t, err, "PUSH_TRANSPORT must be")
	})
}

func TestLoad_Lab5Settings(t *testing.T) {
	cfg, err := load(t, nil)

	require.NoError(t, err)
	require.Equal(t, config.CacheConfig{Shards: 16, TTL: 30 * time.Second, MaxEntries: 10000, CleanupInterval: 10 * time.Second}, cfg.Cache)
}

func TestLoad_MissingLab5Settings(t *testing.T) {
	// What the lab environment puts into .env is required.
	for _, key := range []string{
		keyPushRetryMaxAttempts, "PUSH_BACKOFF_INITIAL", keyPushBackoffMax, keyPushBackoffMultiplier, keyPushBackoffJitter,
		keyPushRateLimitRps, keyPushRateLimitBurst, keyCacheShards, keyCacheTtl, keyCacheMaxEntries,
	} {
		t.Run(key, func(t *testing.T) {
			_, err := load(t, map[string]string{key: ""})
			require.ErrorContains(t, err, key+" is required")
		})
	}
}

func TestLoad_Lab5ExtrasHaveDefaults(t *testing.T) {
	// The lab environment does not know these: the service must start without them.
	absent := map[string]string{}
	for _, key := range []string{
		keyPushTaskBudget, keyPushBreakerFailures, "PUSH_BREAKER_OPEN_TIMEOUT", "PUSH_BREAKER_HALF_OPEN_SUCCESSES",
		keyEventsRetryMaxAttempts, "EVENTS_BACKOFF_INITIAL", "EVENTS_BACKOFF_MAX", "EVENTS_BACKOFF_MULTIPLIER",
		"EVENTS_BACKOFF_JITTER", keyEventsPublishBudget, "CACHE_CLEANUP_INTERVAL",
	} {
		absent[key] = ""
	}

	cfg, err := load(t, absent)

	require.NoError(t, err)
	require.Equal(t, 3*time.Second, cfg.Push.TaskBudget)
	require.Equal(t, config.BreakerConfig{Failures: 5, OpenTimeout: 10 * time.Second, HalfOpenSuccesses: 2}, cfg.Push.Breaker)
	require.Equal(t, 3, cfg.Broker.EventsRetry.MaxAttempts)
	require.Equal(t, 2*time.Second, cfg.Broker.EventsPublishBudget)
	require.Equal(t, 10*time.Second, cfg.Cache.CleanupInterval)
}

func TestLoad_InvalidLab5Settings(t *testing.T) {
	tests := []struct {
		name     string
		override map[string]string
		wantErr  string
	}{
		{"budget below one attempt", map[string]string{keyPushTaskBudget: "500ms"}, "PUSH_TASK_BUDGET (500ms) must not be below PUSH_REQUEST_TIMEOUT"},
		{"no attempts", map[string]string{keyPushRetryMaxAttempts: "0"}, "PUSH_RETRY_MAX_ATTEMPTS must be at least 1"},
		{"max below initial", map[string]string{keyPushBackoffMax: "10ms"}, "PUSH_BACKOFF_MAX must not be below"},
		{"shrinking backoff", map[string]string{keyPushBackoffMultiplier: "0.5"}, "PUSH_BACKOFF_MULTIPLIER must be at least 1"},
		{"jitter above 1", map[string]string{keyPushBackoffJitter: "1.5"}, "PUSH_BACKOFF_JITTER must be between 0 and 1"},
		{"jitter not a number", map[string]string{keyPushBackoffJitter: "some"}, "PUSH_BACKOFF_JITTER: invalid number"},
		{"zero rps", map[string]string{keyPushRateLimitRps: "0"}, "PUSH_RATE_LIMIT_RPS must be positive"},
		{"zero burst", map[string]string{keyPushRateLimitBurst: "0"}, "PUSH_RATE_LIMIT_BURST must be at least 1"},
		{"breaker without failures", map[string]string{keyPushBreakerFailures: "0"}, "PUSH_BREAKER_FAILURES must be at least 1"},
		{"events budget", map[string]string{keyEventsPublishBudget: "0s"}, "EVENTS_PUBLISH_BUDGET must be positive"},
		{"events attempts", map[string]string{keyEventsRetryMaxAttempts: "0"}, "EVENTS_RETRY_MAX_ATTEMPTS must be at least 1"},
		{"no shards", map[string]string{keyCacheShards: "0"}, "CACHE_SHARDS must be at least 1"},
		{"zero ttl", map[string]string{keyCacheTtl: "0s"}, "CACHE_TTL must be positive"},
		{"fewer entries than shards", map[string]string{keyCacheMaxEntries: "4"}, "CACHE_MAX_ENTRIES must be at least CACHE_SHARDS"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := load(t, tt.override)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
