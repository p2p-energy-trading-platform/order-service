package auth

import (
	"context"
	"errors"
	"testing"

	authv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/auth/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"order-service/internal/domain"
)

type userClient struct {
	authv1.AuthServiceClient
	accountStatus string
	err           error
}

func (client userClient) GetUser(_ context.Context, req *authv1.GetUserRequest, _ ...grpc.CallOption) (*authv1.GetUserResponse, error) {
	return &authv1.GetUserResponse{UserId: req.GetUserId(), Status: client.accountStatus}, client.err
}

func TestIsActive(t *testing.T) {
	for _, accountStatus := range []string{"ACTIVE", "PENDING", "SUSPENDED", "DISABLED", ""} {
		active, err := New(userClient{accountStatus: accountStatus}).IsActive(t.Context(), "user-id")
		if err != nil || active != (accountStatus == "ACTIVE") {
			t.Errorf("IsActive for status %q = %v, %v", accountStatus, active, err)
		}
	}

	client := New(userClient{err: status.Error(codes.Unavailable, "offline")})
	if active, err := client.IsActive(t.Context(), "user-id"); active || !errors.Is(err, domain.ErrAuthUnavailable) {
		t.Errorf("IsActive while Auth is down = %v, %v", active, err)
	}
}
