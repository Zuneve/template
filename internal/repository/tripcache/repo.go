// Package tripcache puts an in-memory cache in front of the trip repository
// for the read that screens of the app make all the time: GET a trip by id.
package tripcache

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/infra/cache"
)

// Repository serves GetByID from the cache and goes to the source on a miss.
// Of many concurrent misses of one trip, one reaches the source.
//
// Only reads of the trip for display go through it. Reads under a transaction
// (FOR UPDATE) must see the database, so the use cases that change a trip keep
// using the plain repository and call Invalidate after they commit.
//
// The cache is per process. With several replicas a change made on one is not
// seen by the cache of the others until their TTL runs out; that is the price
// of the TTL being the only cross-replica invalidation here.
type Repository struct {
	source source
	cache  *cache.Cache[domain.Trip]
}

func New(source source, c *cache.Cache[domain.Trip]) *Repository {
	return &Repository{source: source, cache: c}
}

// GetByID returns the trip. Not found and other errors are not cached.
func (r *Repository) GetByID(ctx context.Context, id uuid.UUID) (domain.Trip, error) {
	trip, err := r.cache.GetOrLoad(ctx, id.String(), func(ctx context.Context) (domain.Trip, error) {
		return r.source.GetByID(ctx, id)
	})
	if err != nil {
		return domain.Trip{}, err
	}
	return clone(trip), nil
}

// Invalidate drops the trip from the cache. Call it after the change is
// committed: before the commit a concurrent read would load the old row and
// store it again.
func (r *Repository) Invalidate(ctx context.Context, id uuid.UUID) {
	r.cache.Invalidate(ctx, id.String())
}

// clone gives every caller its own copy of the pointer fields, so that nobody
// can change what the cache holds for the others.
func clone(t domain.Trip) domain.Trip {
	if t.FinishedAt != nil {
		v := *t.FinishedAt
		t.FinishedAt = &v
	}
	if t.LastPositionAt != nil {
		v := *t.LastPositionAt
		t.LastPositionAt = &v
	}
	return t
}
