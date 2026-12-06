package server

import (
	"context"

	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
)

// tripService adapts the one-method-per-package handlers to the generated
// TripServiceServer interface. It holds no logic of its own.
type tripService struct {
	tripv1.UnimplementedTripServiceServer

	create        createTripHandler
	get           getTripHandler
	finish        finishTripHandler
	addPosition   addPositionHandler
	listPositions listPositionsHandler
}

func (s *tripService) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.create.Handle(ctx, req)
}

func (s *tripService) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.get.Handle(ctx, req)
}

func (s *tripService) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finish.Handle(ctx, req)
}

func (s *tripService) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.addPosition.Handle(ctx, req)
}

func (s *tripService) ListPositions(
	ctx context.Context, req *tripv1.ListPositionsRequest,
) (*tripv1.ListPositionsResponse, error) {
	return s.listPositions.Handle(ctx, req)
}
