package tripcommands

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	domain "github.com/Zuneve/template/internal/domain/trip"
	createusecase "github.com/Zuneve/template/internal/usecase/trip/createfromcommand"
)

// createTripCommand is the body of trip.commands.v1 as it arrives. Every
// field is a pointer, so a missing field can be told from a zero value; the
// producer is not under our control and the format has no schema.
type createTripCommand struct {
	CommandID  *string    `json:"command_id"`
	UserID     *string    `json:"user_id"`
	DriverID   *string    `json:"driver_id"`
	StartPoint *point     `json:"start_point"`
	EndPoint   *point     `json:"end_point"`
	Price      *int64     `json:"price"`
	IssuedAt   *time.Time `json:"issued_at"`
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

// decode reads a command and checks its shape: valid JSON, every required
// field present, identifiers that are UUIDs. Unknown fields are ignored, so
// the producer can add fields without breaking us. What is left to the
// business rules (coordinate ranges, price) is checked by the usecase.
// Every field of the contract is required, issued_at included.
func decode(data []byte) (createusecase.Input, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return createusecase.Input{}, errors.New("message body is empty")
	}

	var c createTripCommand
	if err := json.Unmarshal(data, &c); err != nil {
		return createusecase.Input{}, fmt.Errorf("message is not a valid command: %w", err)
	}

	commandID, err := requiredUUID("command_id", c.CommandID)
	if err != nil {
		return createusecase.Input{}, err
	}
	userID, err := requiredUUID("user_id", c.UserID)
	if err != nil {
		return createusecase.Input{}, err
	}
	driverID, err := requiredUUID("driver_id", c.DriverID)
	if err != nil {
		return createusecase.Input{}, err
	}
	start, err := requiredPoint("start_point", c.StartPoint)
	if err != nil {
		return createusecase.Input{}, err
	}
	end, err := requiredPoint("end_point", c.EndPoint)
	if err != nil {
		return createusecase.Input{}, err
	}
	if c.Price == nil {
		return createusecase.Input{}, errors.New("price is required")
	}
	// issued_at is part of the command contract. The usecase does not use it,
	// but a message without it is not a command we agreed on.
	if c.IssuedAt == nil {
		return createusecase.Input{}, errors.New("issued_at is required")
	}

	return createusecase.Input{
		CommandID:  commandID,
		UserID:     userID,
		DriverID:   driverID,
		StartPoint: start,
		EndPoint:   end,
		Price:      *c.Price,
	}, nil
}

func requiredUUID(field string, value *string) (uuid.UUID, error) {
	if value == nil {
		return uuid.Nil, fmt.Errorf("%s is required", field)
	}
	id, err := uuid.Parse(*value)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%s must be a valid UUID", field)
	}
	return id, nil
}

func requiredPoint(field string, p *point) (domain.Point, error) {
	if p == nil {
		return domain.Point{}, fmt.Errorf("%s is required", field)
	}
	if p.Latitude == nil {
		return domain.Point{}, fmt.Errorf("%s.latitude is required", field)
	}
	if p.Longitude == nil {
		return domain.Point{}, fmt.Errorf("%s.longitude is required", field)
	}
	return domain.Point{Latitude: *p.Latitude, Longitude: *p.Longitude}, nil
}
