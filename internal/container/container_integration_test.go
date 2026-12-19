//go:build integration

package container_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/Zuneve/template/internal/config"
	"github.com/Zuneve/template/internal/container"
	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/infra/telemetry"
	triprepo "github.com/Zuneve/template/internal/repository/trip"
	"github.com/Zuneve/template/internal/testutil"
)

const (
	waitLimit    = 10 * time.Second
	checkEvery   = 50 * time.Millisecond
	staleHorizon = time.Hour
)

// fakePush is the Push Service: it remembers which trips it was asked about.
type fakePush struct {
	*httptest.Server

	mu      sync.Mutex
	pushed  map[string]int
	drivers map[string]string
}

func newFakePush(t *testing.T) *fakePush {
	t.Helper()

	f := &fakePush{pushed: map[string]int{}, drivers: map[string]string{}}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			RecipientID string            `json:"recipient_id"`
			Kind        string            `json:"kind"`
			Data        map[string]string `json:"data"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)

		f.mu.Lock()
		f.pushed[body.Data["trip_id"]]++
		f.drivers[body.Data["trip_id"]] = body.RecipientID
		f.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakePush) count(tripID uuid.UUID) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pushed[tripID.String()]
}

func (f *fakePush) driver(tripID uuid.UUID) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.drivers[tripID.String()]
}

// testBroker is a set of fresh topics for one test: the container must neither
// read the real command topic (it would replay old messages) nor join the
// real consumer group.
type testBroker struct {
	brokers  []string
	commands string
	dlq      string
	events   string
	group    string
}

func newTestBroker(t *testing.T) testBroker {
	t.Helper()

	addrs := os.Getenv("BROKER_BROKERS")
	require.NotEmpty(t, addrs, "BROKER_BROKERS is not set: start the environment with `tripgoctl environment start`")

	suffix := uuid.NewString()
	b := testBroker{
		brokers:  strings.Split(addrs, ","),
		commands: "test.commands." + suffix,
		dlq:      "test.commands.dlq." + suffix,
		events:   "test.events." + suffix,
		group:    "test-group-" + suffix,
	}

	transport := &kafkago.Transport{}
	client := &kafkago.Client{Addr: kafkago.TCP(b.brokers...), Transport: transport}
	topics := []string{b.commands, b.dlq, b.events}
	configs := make([]kafkago.TopicConfig, 0, len(topics))
	for _, name := range topics {
		configs = append(configs, kafkago.TopicConfig{Topic: name, NumPartitions: 1, ReplicationFactor: 1})
	}
	resp, err := client.CreateTopics(t.Context(), &kafkago.CreateTopicsRequest{Topics: configs})
	require.NoError(t, err)
	for _, name := range topics {
		require.NoError(t, resp.Errors[name])
	}
	t.Cleanup(func() {
		_, _ = client.DeleteTopics(context.Background(), &kafkago.DeleteTopicsRequest{Topics: topics})
		transport.CloseIdleConnections()
	})
	return b
}

func (b testBroker) env(t *testing.T) {
	t.Helper()

	t.Setenv("TRIP_COMMANDS_TOPIC", b.commands)
	t.Setenv("TRIP_COMMANDS_DLQ_TOPIC", b.dlq)
	t.Setenv("TRIP_EVENTS_TOPIC", b.events)
	t.Setenv("CONSUMER_GROUP", b.group)
}

func startContainer(t *testing.T, pushURL string) *container.Container {
	t.Helper()
	return startContainerOn(t, pushURL, newTestBroker(t))
}

func startContainerOn(t *testing.T, pushURL string, b testBroker) *container.Container {
	t.Helper()

	b.env(t)
	t.Setenv("POSITION_CHECK_INTERVAL", checkEvery.String())
	t.Setenv("POSITION_STALE_AFTER", staleHorizon.String())
	// The fake Push Service speaks HTTP, so the HTTP client is picked explicitly.
	t.Setenv("PUSH_TRANSPORT", "http")
	t.Setenv("PUSH_HTTP_URL", pushURL)
	cfg, err := config.Load()
	require.NoError(t, err)

	logger := telemetry.NewLogger(testWriter{t}, cfg.LogLevel)
	tel, err := telemetry.Setup(t.Context(), "test", logger)
	require.NoError(t, err)

	app, err := container.New(t.Context(), cfg, logger, tel)
	require.NoError(t, err)

	app.StartBackground(context.WithoutCancel(t.Context()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
		defer cancel()
		require.NoError(t, app.StopBackground(ctx))
		require.NoError(t, tel.Shutdown(ctx))
		app.Close()
	})
	return app
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

func createStaleTrip(t *testing.T) domain.Trip {
	t.Helper()

	pool := testutil.Pool(t)
	tr, err := domain.New(domain.NewParams{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		StartPoint: domain.Point{Latitude: 55.75, Longitude: 37.61},
		EndPoint:   domain.Point{Latitude: 59.93, Longitude: 30.33},
		Price:      1500,
		StartedAt:  time.Now().UTC().Add(-2 * staleHorizon).Truncate(time.Microsecond),
	})
	require.NoError(t, err)
	testutil.CleanupTrips(t, pool, tr.ID)
	require.NoError(t, triprepo.New(pool).Create(t.Context(), tr))
	return tr
}

func TestBackground_StaleTripIsPushedAndAPositionStopsIt(t *testing.T) {
	push := newFakePush(t)
	trip := createStaleTrip(t)
	clock := createStaleTrip(t)
	app := startContainer(t, push.URL)

	require.Eventually(t, func() bool { return push.count(trip.ID) > 0 }, waitLimit, 10*time.Millisecond,
		"the silent trip must be pushed")
	require.Equal(t, trip.DriverID.String(), push.driver(trip.ID), "the push goes to the trip's driver")

	body := `{"coordinates":{"latitude":59.93,"longitude":30.33},"recorded_at":"` + time.Now().UTC().Format(time.RFC3339Nano) + `"}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+trip.ID.String()+"/positions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	app.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

	// The second silent trip is a clock that needs no sleeping: every push to it
	// means one more scanner pass. A push of the first trip that was already
	// queued or in flight when the position arrived may still land, so the
	// baseline is taken only after two further passes; after that the first
	// trip is fresh and must stay untouched for three more.
	sinceSent := push.count(clock.ID)
	waitForPushes(t, push, clock.ID, sinceSent+2)
	settled := push.count(trip.ID)
	waitForPushes(t, push, clock.ID, push.count(clock.ID)+3)
	require.Equal(t, settled, push.count(trip.ID), "a trip that reported a position is not pushed any more")
}

func waitForPushes(t *testing.T, push *fakePush, tripID uuid.UUID, atLeast int) {
	t.Helper()

	require.Eventually(t, func() bool { return push.count(tripID) >= atLeast }, waitLimit, 5*time.Millisecond,
		"the scanner must keep polling the silent trip")
}

func TestBackground_ShutdownLeavesNoGoroutines(t *testing.T) {
	push := newFakePush(t)
	before := goleak.IgnoreCurrent()

	t.Run("run", func(t *testing.T) {
		trip := createStaleTrip(t)
		startContainer(t, push.URL)
		require.Eventually(t, func() bool { return push.count(trip.ID) > 0 }, waitLimit, 10*time.Millisecond)
	})

	push.Close()
	goleak.VerifyNone(t, before)
}

// publish puts one message into a topic, the way a person does it in Redpanda Console.
func publish(t *testing.T, b testBroker, topic, key, value string) {
	t.Helper()

	transport := &kafkago.Transport{}
	w := &kafkago.Writer{
		Addr: kafkago.TCP(b.brokers...), Topic: topic, Transport: transport,
		Balancer: &kafkago.Hash{}, BatchTimeout: time.Millisecond, RequiredAcks: kafkago.RequireAll,
	}
	defer transport.CloseIdleConnections()
	defer func() { require.NoError(t, w.Close()) }()

	require.NoError(t, w.WriteMessages(t.Context(), kafkago.Message{Key: []byte(key), Value: []byte(value)}))
}

// readFirst reads the first message of a one-partition topic.
func readFirst(t *testing.T, b testBroker, topic string) kafkago.Message {
	t.Helper()

	r := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers: b.brokers, Topic: topic, Partition: 0, MinBytes: 1, MaxBytes: 1 << 20, MaxWait: 100 * time.Millisecond,
	})
	defer func() { require.NoError(t, r.Close()) }()
	require.NoError(t, r.SetOffset(0))

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	m, err := r.ReadMessage(ctx)
	require.NoError(t, err, "no message in %s", topic)
	return m
}

func headersOf(m kafkago.Message) map[string]string {
	out := map[string]string{}
	for _, h := range m.Headers {
		out[h.Key] = string(h.Value)
	}
	return out
}

func commandBody(commandID, driverID uuid.UUID) string {
	return `{"command_id":"` + commandID.String() + `","user_id":"` + uuid.NewString() + `","driver_id":"` + driverID.String() +
		`","start_point":{"latitude":59.9,"longitude":30.3},"end_point":{"latitude":59.8,"longitude":30.4},"price":1450,` +
		`"issued_at":"2026-08-24T12:00:00Z"}`
}

func tripsOf(t *testing.T, driverID uuid.UUID) []uuid.UUID {
	t.Helper()

	rows, err := testutil.Pool(t).Query(context.Background(), `SELECT id FROM trips WHERE driver_id = $1`, driverID)
	require.NoError(t, err)
	defer rows.Close()
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}

func cleanupCommand(t *testing.T, commandID, driverID uuid.UUID) {
	t.Helper()

	t.Cleanup(func() {
		pool := testutil.Pool(t)
		ids := tripsOf(t, driverID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM processed_commands WHERE command_id = $1`, commandID)
		testutil.CleanupTrips(t, pool, ids...)
	})
}

func TestConsumer_CommandInRealTopicCreatesTripOnce(t *testing.T) {
	push := newFakePush(t)
	b := newTestBroker(t)
	startContainerOn(t, push.URL, b)
	commandID, driverID := uuid.New(), uuid.New()
	cleanupCommand(t, commandID, driverID)

	publish(t, b, b.commands, driverID.String(), commandBody(commandID, driverID))
	require.Eventually(t, func() bool { return len(tripsOf(t, driverID)) == 1 }, 30*time.Second, 100*time.Millisecond,
		"a valid command must create a trip")

	// The same command again, then a marker command: when the marker is
	// handled the repeat before it has certainly been handled too.
	publish(t, b, b.commands, driverID.String(), commandBody(commandID, driverID))
	markerCommand, markerDriver := uuid.New(), uuid.New()
	cleanupCommand(t, markerCommand, markerDriver)
	publish(t, b, b.commands, markerDriver.String(), commandBody(markerCommand, markerDriver))
	require.Eventually(t, func() bool { return len(tripsOf(t, markerDriver)) == 1 }, 30*time.Second, 100*time.Millisecond)

	require.Len(t, tripsOf(t, driverID), 1, "the repeat must not create a second trip")
	// The repeat is not an error: nothing reached the DLQ.
	r := kafkago.NewReader(kafkago.ReaderConfig{Brokers: b.brokers, Topic: b.dlq, Partition: 0, MaxWait: 200 * time.Millisecond})
	defer func() { require.NoError(t, r.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := r.ReadMessage(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the DLQ must stay empty")
}

func TestConsumer_BrokenMessageGoesToDLQAndDoesNotBlockThePartition(t *testing.T) {
	push := newFakePush(t)
	b := newTestBroker(t)
	startContainerOn(t, push.URL, b)
	commandID, driverID := uuid.New(), uuid.New()
	cleanupCommand(t, commandID, driverID)

	publish(t, b, b.commands, "same-key", `{"this is": not json`)
	publish(t, b, b.commands, "same-key", commandBody(commandID, driverID))

	dead := readFirst(t, b, b.dlq)
	headers := headersOf(dead)
	require.Equal(t, `{"this is": not json`, string(dead.Value), "the message goes as it came")
	require.Equal(t, "same-key", string(dead.Key))
	require.Equal(t, "invalid_message", headers["dlq.reason"])
	require.NotEmpty(t, headers["dlq.error"])
	require.Equal(t, b.commands, headers["dlq.original_topic"])
	require.Equal(t, "0", headers["dlq.original_partition"])
	require.Equal(t, "0", headers["dlq.original_offset"])
	require.NotEmpty(t, headers["dlq.occurred_at"])

	require.Eventually(t, func() bool { return len(tripsOf(t, driverID)) == 1 }, 30*time.Second, 100*time.Millisecond,
		"the valid command behind the broken one must still be handled")
}

func TestConsumer_CommandWithoutIssuedAtGoesToDLQ(t *testing.T) {
	push := newFakePush(t)
	b := newTestBroker(t)
	startContainerOn(t, push.URL, b)
	commandID, driverID := uuid.New(), uuid.New()
	cleanupCommand(t, commandID, driverID)

	body := strings.Replace(commandBody(commandID, driverID), `,"issued_at":"2026-08-24T12:00:00Z"`, "", 1)
	require.NotContains(t, body, "issued_at")
	publish(t, b, b.commands, driverID.String(), body)

	dead := readFirst(t, b, b.dlq)
	require.Equal(t, "invalid_message", headersOf(dead)["dlq.reason"])
	require.Contains(t, headersOf(dead)["dlq.error"], "issued_at")
	require.Empty(t, tripsOf(t, driverID), "a command without issued_at must not create a trip")
}

func TestConsumer_BusyDriverIsAConflictAndGoesToDLQ(t *testing.T) {
	push := newFakePush(t)
	b := newTestBroker(t)
	startContainerOn(t, push.URL, b)
	firstCommand, secondCommand, driverID := uuid.New(), uuid.New(), uuid.New()
	cleanupCommand(t, firstCommand, driverID)
	cleanupCommand(t, secondCommand, driverID)

	publish(t, b, b.commands, driverID.String(), commandBody(firstCommand, driverID))
	publish(t, b, b.commands, driverID.String(), commandBody(secondCommand, driverID))

	dead := readFirst(t, b, b.dlq)
	require.Equal(t, "driver_busy", headersOf(dead)["dlq.reason"], "a new command for a busy driver is a conflict")
	require.Len(t, tripsOf(t, driverID), 1)
}

func TestProducer_FinishedTripPublishesEvent(t *testing.T) {
	push := newFakePush(t)
	b := newTestBroker(t)
	app := startContainerOn(t, push.URL, b)
	driverID := uuid.New()
	var tripID uuid.UUID
	t.Cleanup(func() { testutil.CleanupTrips(t, testutil.Pool(t), tripID) })

	create := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/trips", strings.NewReader(
		`{"user_id":"`+uuid.NewString()+`","driver_id":"`+driverID.String()+
			`","start_point":{"latitude":1,"longitude":2},"end_point":{"latitude":3,"longitude":4},"price":700}`,
	))
	req.Header.Set("Content-Type", "application/json")
	app.Handler().ServeHTTP(create, req)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())
	var created struct {
		ID uuid.UUID `json:"id"`
	}
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &created))
	tripID = created.ID

	finish := httptest.NewRecorder()
	app.Handler().ServeHTTP(finish, httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+tripID.String()+"/finish", nil))
	require.Equal(t, http.StatusOK, finish.Code, finish.Body.String())

	m := readFirst(t, b, b.events)
	headers := headersOf(m)
	require.Equal(t, tripID.String(), string(m.Key))
	require.Equal(t, "trip.completed", headers["event_type"])
	require.Equal(t, "application/json", headers["content-type"])
	var body map[string]any
	require.NoError(t, json.Unmarshal(m.Value, &body))
	require.Equal(t, headers["event_id"], body["event_id"])
	require.Equal(t, tripID.String(), body["trip_id"])
	require.Equal(t, driverID.String(), body["driver_id"])
	require.InDelta(t, 700, body["price"], 0)
}

// httpTrip runs one request through the HTTP handler and decodes the trip.
func httpTrip(t *testing.T, app *container.Container, method, path, body string, wantStatus int) map[string]any {
	t.Helper()

	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	app.Handler().ServeHTTP(rec, req)
	require.Equal(t, wantStatus, rec.Code, rec.Body.String())

	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return out
}

func TestGetTrip_CacheNeverShowsAStaleTrip(t *testing.T) {
	push := newFakePush(t)
	app := startContainer(t, push.URL)
	driverID := uuid.New()
	created := httpTrip(t, app, http.MethodPost, "/api/v1/trips",
		`{"user_id":"`+uuid.NewString()+`","driver_id":"`+driverID.String()+
			`","start_point":{"latitude":1,"longitude":2},"end_point":{"latitude":3,"longitude":4},"price":700}`,
		http.StatusCreated)
	id := created["id"].(string)
	tripID := uuid.MustParse(id)
	t.Cleanup(func() { testutil.CleanupTrips(t, testutil.Pool(t), tripID) })
	path := "/api/v1/trips/" + id

	// Read twice: the second answer comes from the cache.
	for range 2 {
		got := httpTrip(t, app, http.MethodGet, path, "", http.StatusOK)
		require.Equal(t, "active", got["status"])
		require.Nil(t, got["last_position_at"])
	}

	// A position changes last_position_at: the next read must show it.
	recorded := time.Now().UTC().Truncate(time.Microsecond)
	httpTrip(t, app, http.MethodPost, path+"/positions",
		`{"coordinates":{"latitude":59.93,"longitude":30.33},"recorded_at":"`+recorded.Format(time.RFC3339Nano)+`"}`,
		http.StatusCreated)
	got := httpTrip(t, app, http.MethodGet, path, "", http.StatusOK)
	require.NotNil(t, got["last_position_at"], "the cached trip was invalidated by the new position")

	// Finishing changes the status: the next read must show completed.
	httpTrip(t, app, http.MethodPost, path+"/finish", "", http.StatusOK)
	got = httpTrip(t, app, http.MethodGet, path, "", http.StatusOK)
	require.Equal(t, "completed", got["status"], "the cached trip was invalidated by the finish")
	require.NotNil(t, got["finished_at"])
}
