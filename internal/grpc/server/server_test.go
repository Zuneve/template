package server_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
	"github.com/Zuneve/template/internal/grpc/server"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type env struct {
	create        *MockcreateTripHandler
	get           *MockgetTripHandler
	finish        *MockfinishTripHandler
	addPosition   *MockaddPositionHandler
	listPositions *MocklistPositionsHandler
	metrics       *MockrpcMetrics

	srv  *server.Server
	conn *grpc.ClientConn
	done chan error
}

func start(t *testing.T) *env {
	t.Helper()

	ctrl := gomock.NewController(t)
	e := &env{
		create:        NewMockcreateTripHandler(ctrl),
		get:           NewMockgetTripHandler(ctrl),
		finish:        NewMockfinishTripHandler(ctrl),
		addPosition:   NewMockaddPositionHandler(ctrl),
		listPositions: NewMocklistPositionsHandler(ctrl),
		metrics:       NewMockrpcMetrics(ctrl),
		done:          make(chan error, 1),
	}
	e.metrics.EXPECT().RPCServerFinished(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	e.srv = server.New(server.Deps{
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		TracerProvider: tp,
		Propagator:     propagation.TraceContext{},
		Metrics:        e.metrics,
	}, e.create, e.get, e.finish, e.addPosition, e.listPositions)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { e.done <- e.srv.Serve(lis) }()

	e.conn, err = grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = e.conn.Close()
		_ = e.srv.Shutdown(context.Background())
		<-e.done
	})
	return e
}

func TestServer_RoutesEveryMethod(t *testing.T) {
	e := start(t)
	client := tripv1.NewTripServiceClient(e.conn)
	ctx := context.Background()

	e.create.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(&tripv1.Trip{Id: "create"}, nil)
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(&tripv1.Trip{Id: "get"}, nil)
	e.finish.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(&tripv1.Trip{Id: "finish"}, nil)
	e.addPosition.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(&tripv1.Position{TripId: "add"}, nil)
	e.listPositions.EXPECT().Handle(gomock.Any(), gomock.Any()).
		Return(&tripv1.ListPositionsResponse{Positions: []*tripv1.Position{{Id: 1}}}, nil)

	created, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{})
	require.NoError(t, err)
	require.Equal(t, "create", created.GetId())

	got, err := client.GetTrip(ctx, &tripv1.GetTripRequest{})
	require.NoError(t, err)
	require.Equal(t, "get", got.GetId())

	finished, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{})
	require.NoError(t, err)
	require.Equal(t, "finish", finished.GetId())

	added, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{RecordedAt: timestamppb.Now()})
	require.NoError(t, err)
	require.Equal(t, "add", added.GetTripId())

	listed, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{})
	require.NoError(t, err)
	require.Len(t, listed.GetPositions(), 1)
}

func TestServer_HandlerStatusReachesClient(t *testing.T) {
	e := start(t)
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.NotFound, "trip not found"))

	_, err := tripv1.NewTripServiceClient(e.conn).GetTrip(context.Background(), &tripv1.GetTripRequest{})

	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestServer_PanicBecomesInternalAndServerSurvives(t *testing.T) {
	e := start(t)
	client := tripv1.NewTripServiceClient(e.conn)
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error) { panic("boom") },
	)
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(&tripv1.Trip{Id: "again"}, nil)

	_, err := client.GetTrip(context.Background(), &tripv1.GetTripRequest{})
	require.Equal(t, codes.Internal, status.Code(err))

	got, err := client.GetTrip(context.Background(), &tripv1.GetTripRequest{})
	require.NoError(t, err)
	require.Equal(t, "again", got.GetId())
}

func TestServer_Health(t *testing.T) {
	e := start(t)
	client := healthpb.NewHealthClient(e.conn)

	for _, service := range []string{"", "tripgo.trip.v1.TripService"} {
		resp, err := client.Check(context.Background(), &healthpb.HealthCheckRequest{Service: service})
		require.NoError(t, err)
		require.Equal(t, healthpb.HealthCheckResponse_SERVING, resp.GetStatus())
	}
}

func TestServer_ReflectionListsTripService(t *testing.T) {
	e := start(t)
	stream, err := reflectionpb.NewServerReflectionClient(e.conn).ServerReflectionInfo(context.Background())
	require.NoError(t, err)

	require.NoError(t, stream.Send(&reflectionpb.ServerReflectionRequest{
		MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{ListServices: ""},
	}))
	resp, err := stream.Recv()
	require.NoError(t, err)
	require.NoError(t, stream.CloseSend())

	services := resp.GetListServicesResponse().GetService()
	names := make([]string, 0, len(services))
	for _, s := range services {
		names = append(names, s.GetName())
	}
	require.Contains(t, names, "tripgo.trip.v1.TripService")
	require.Contains(t, names, "grpc.health.v1.Health")
}

func TestServer_ShutdownWaitsForCallInFlight(t *testing.T) {
	e := start(t)
	entered, release := make(chan struct{}), make(chan struct{})
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error) {
			close(entered)
			<-release
			return &tripv1.Trip{Id: "slow"}, nil
		},
	)

	callErr := make(chan error, 1)
	go func() {
		_, err := tripv1.NewTripServiceClient(e.conn).GetTrip(context.Background(), &tripv1.GetTripRequest{})
		callErr <- err
	}()
	<-entered

	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- e.srv.Shutdown(context.Background()) }()

	select {
	case <-shutdownErr:
		t.Fatal("Shutdown returned while a call was still running")
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	require.NoError(t, <-callErr, "the call in flight must complete")
	require.NoError(t, <-shutdownErr)
}

func TestServer_ShutdownGivesUpWhenContextExpires(t *testing.T) {
	e := start(t)
	entered, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(release) })
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ *tripv1.GetTripRequest) (*tripv1.Trip, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil, ctx.Err()
		},
	)

	go func() {
		_, _ = tripv1.NewTripServiceClient(e.conn).GetTrip(context.Background(), &tripv1.GetTripRequest{})
	}()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	require.ErrorIs(t, e.srv.Shutdown(ctx), context.DeadlineExceeded)
}
