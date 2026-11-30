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
	role          string
	err           error
}

func (client userClient) GetUser(_ context.Context, req *authv1.GetUserRequest, _ ...grpc.CallOption) (*authv1.GetUserResponse, error) {
	return &authv1.GetUserResponse{UserId: req.GetUserId(), Status: client.accountStatus, Role: client.role}, client.err
}

func TestCanTrade(t *testing.T) {
	for _, tt := range []struct {
		status string
		role   string
		want   bool
	}{
		{"ACTIVE", "user", true},
		{"ACTIVE", "admin", false},
		{"ACTIVE", "", false},
		{"PENDING", "user", false},
		{"SUSPENDED", "user", false},
		{"DISABLED", "user", false},
		{"", "user", false},
	} {
		allowed, err := New(userClient{accountStatus: tt.status, role: tt.role}).CanTrade(t.Context(), "user-id")
		if err != nil || allowed != tt.want {
			t.Errorf("CanTrade for status %q and role %q = %v, %v", tt.status, tt.role, allowed, err)
		}
	}

	client := New(userClient{err: status.Error(codes.Unavailable, "offline")})
	if allowed, err := client.CanTrade(t.Context(), "user-id"); allowed || !errors.Is(err, domain.ErrAuthUnavailable) {
		t.Errorf("CanTrade while Auth is down = %v, %v", allowed, err)
	}
}
