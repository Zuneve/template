// Package dto converts between the protobuf messages of the trip contract and
// the domain model. It is the only place where generated gRPC types meet
// domain types: neither the domain nor the usecases know about protobuf.
package dto

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Zuneve/template/internal/domain/trip"
	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
)

// Trip converts a domain trip to its protobuf form. Times are UTC; a missing
// finish time stays nil. last_position_at is not filled: the domain trip does
// not carry it, and HTTP does not return it either.
func Trip(t domain.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:         t.ID.String(),
		UserId:     t.UserID.String(),
		DriverId:   t.DriverID.String(),
		StartPoint: Coordinates(t.StartPoint),
		EndPoint:   Coordinates(t.EndPoint),
		Price:      t.Price,
		Status:     Status(t.Status),
		StartedAt:  timestamp(t.StartedAt),
		FinishedAt: timestampPtr(t.FinishedAt),
	}
}

func Position(p domain.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          p.ID,
		TripId:      p.TripID.String(),
		Coordinates: Coordinates(p.Point),
		RecordedAt:  timestamp(p.RecordedAt),
	}
}

// Positions builds the response so that an empty route is an empty list,
// not an absent one.
func Positions(ps []domain.Position) *tripv1.ListPositionsResponse {
	out := make([]*tripv1.Position, 0, len(ps))
	for _, p := range ps {
		out = append(out, Position(p))
	}
	return &tripv1.ListPositionsResponse{Positions: out}
}

func Coordinates(p domain.Point) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: p.Latitude, Longitude: p.Longitude}
}

func Status(s domain.Status) tripv1.TripStatus {
	switch s {
	case domain.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domain.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

// ParseUUID reads an identifier from a request field. A bad value is a
// validation error that names the field, so the client sees what to fix.
func ParseUUID(field, value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return uuid.Nil, &domain.ValidationError{Field: field, Reason: "must be a valid UUID"}
	}
	return id, nil
}

// ParsePoint reads required coordinates. Range checks stay in the domain.
func ParsePoint(field string, c *tripv1.Coordinates) (domain.Point, error) {
	if c == nil {
		return domain.Point{}, &domain.ValidationError{Field: field, Reason: "is required"}
	}
	return domain.Point{Latitude: c.GetLatitude(), Longitude: c.GetLongitude()}, nil
}

// ParseTime reads a required timestamp and returns it in UTC.
func ParseTime(field string, ts *timestamppb.Timestamp) (time.Time, error) {
	if ts == nil {
		return time.Time{}, &domain.ValidationError{Field: field, Reason: "is required"}
	}
	if err := ts.CheckValid(); err != nil {
		return time.Time{}, &domain.ValidationError{Field: field, Reason: "must be a valid timestamp"}
	}
	return ts.AsTime(), nil
}

// timestamp maps the zero time to nil: "not set" must not travel as year 1.
func timestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

func timestampPtr(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamp(*t)
}
