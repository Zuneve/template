package tripcache

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/Zuneve/template/internal/domain/trip"
)

type source interface {
	GetByID(ctx context.Context, id uuid.UUID) (domain.Trip, error)
}
