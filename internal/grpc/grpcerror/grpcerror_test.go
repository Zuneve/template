package grpcerror_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/grpc/grpcerror"
)

func TestStatus(t *testing.T) {
	tests := []struct {
		name string
		err  error
		code codes.Code
	}{
		{"validation", &domain.ValidationError{Field: "price", Reason: "must be >= 0"}, codes.InvalidArgument},
		{"wrapped validation", fmt.Errorf("create: %w", &domain.ValidationError{Field: "x", Reason: "y"}), codes.InvalidArgument},
		{"trip not found", domain.ErrTripNotFound, codes.NotFound},
		{"wrapped trip not found", fmt.Errorf("get: %w", domain.ErrTripNotFound), codes.NotFound},
		{"trip completed", domain.ErrTripCompleted, codes.FailedPrecondition},
		{"driver busy", domain.ErrDriverBusy, codes.AlreadyExists},
		{"unknown", errors.New("pq: connection refused"), codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.code, status.Code(grpcerror.Status(tt.err)))
		})
	}
}

func TestStatus_NilIsNil(t *testing.T) {
	require.NoError(t, grpcerror.Status(nil))
}

func TestStatus_ValidationKeepsText(t *testing.T) {
	err := grpcerror.Status(&domain.ValidationError{Field: "price", Reason: "must be >= 0"})

	require.Equal(t, "price must be >= 0", status.Convert(err).Message())
}

func TestStatus_InternalHidesDetails(t *testing.T) {
	err := grpcerror.Status(errors.New("password=secret in connection string"))

	require.NotContains(t, status.Convert(err).Message(), "secret")
}
