package transfer_test

import (
	"context"
	"errors"
	"testing"

	walletv1 "github.com/chuongtran01/payments/gen/wallet/v1"
	"github.com/chuongtran01/payments/internal/transfer"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// holdClient answers every hold with err.
type holdClient struct {
	walletv1.HoldServiceClient
	err error
}

func (c holdClient) Hold(context.Context, *walletv1.HoldRequest, ...grpc.CallOption) (*walletv1.HoldResponse, error) {
	return nil, c.err
}

// The wallet's answers to a hold the transfer can never get: the saga fails
// the transfer, with a reason. Anything else is an outage, and it retries.
func TestHoldRejections(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		err    error
		reason string // empty: not a rejection
	}{
		{"not the sender's wallet", status.Error(codes.NotFound, "wallet not found"), "wallet_not_found"},
		{"bad request", status.Error(codes.InvalidArgument, "bad amount"), "invalid_request"},
		{"refused", status.Error(codes.FailedPrecondition, "frozen"), "failed_precondition"},
		{"wallet down", status.Error(codes.Unavailable, "down"), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := transfer.NewWallet(holdClient{err: tt.err}).Hold(t.Context(), transfer.Transfer{ID: uuid.New()})
			var rejected *transfer.Rejection
			switch {
			case tt.reason == "" && errors.As(err, &rejected):
				t.Errorf("err = %v, want a retry, not a rejection", err)
			case tt.reason != "" && (!errors.As(err, &rejected) || rejected.Reason != tt.reason):
				t.Errorf("err = %v, want a rejection for %s", err, tt.reason)
			}
		})
	}
}
