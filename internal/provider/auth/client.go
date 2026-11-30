package auth

import (
	"context"
	"time"

	authv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/auth/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"order-service/internal/domain"
)

const callTimeout = time.Second

type Client struct {
	client authv1.AuthServiceClient
}

func New(client authv1.AuthServiceClient) *Client {
	return &Client{client: client}
}

func (client *Client) CanTrade(ctx context.Context, userID string) (bool, error) {
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	response, err := client.client.GetUser(callCtx, &authv1.GetUserRequest{UserId: userID})
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if status.Code(err) == codes.NotFound {
			return false, nil
		}
		return false, domain.ErrAuthUnavailable
	}

	// KYC does not currently determine trading eligibility.
	return response.GetStatus() == "ACTIVE" && response.GetRole() == "user", nil
}
