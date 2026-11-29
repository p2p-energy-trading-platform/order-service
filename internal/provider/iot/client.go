package iot

import (
	"context"
	"errors"
	"time"

	iotv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/iot/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"order-service/internal/domain"
)

const (
	callTimeout  = time.Second
	orderTimeout = 2 * time.Second
)

type Client struct {
	client iotv1.IotServiceClient
}

func New(client iotv1.IotServiceClient) *Client { return &Client{client: client} }

func (client *Client) ResolveParticipant(ctx context.Context, userID string, side domain.Side, now time.Time) (domain.Participant, error) {
	if userID == "" {
		return domain.Participant{}, domain.ErrInternal
	}
	orderCtx, cancel := context.WithTimeout(ctx, orderTimeout)
	defer cancel()

	response, err := client.listHouses(orderCtx, userID)
	if err != nil {
		return domain.Participant{}, err
	}
	if len(response.GetHouses()) == 0 {
		return domain.Participant{}, domain.ErrMeterNotRegistered
	}
	if len(response.GetHouses()) > 1 || response.GetNextPageToken() != "" {
		return domain.Participant{}, domain.ErrHouseAmbiguous
	}

	house := response.GetHouses()[0]
	if house == nil || house.GetGrid() == nil || house.GetGrid().GetGridId() == "" || house.GetHouseId() == "" || house.GetMeterId() == "" {
		return domain.Participant{}, domain.NewValidationError("house", "IoT returned incomplete house data")
	}
	participant := domain.Participant{
		HouseID: house.GetHouseId(), MeterID: house.GetMeterId(), GridID: house.GetGrid().GetGridId(),
	}
	if side == domain.SideBuy {
		return participant, nil
	}
	if house.GetMeterStatus() != iotv1.MeterStatus_METER_STATUS_ONLINE {
		return domain.Participant{}, domain.ErrMeterOffline
	}
	if house.RatedSolarKw == nil {
		return domain.Participant{}, domain.ErrEnergyInsufficient
	}

	reading, err := client.latestReading(orderCtx, userID, house.GetHouseId())
	if err != nil {
		return domain.Participant{}, err
	}
	if reading == nil || reading.GetMeasuredAt() == nil || !reading.GetMeasuredAt().IsValid() {
		return domain.Participant{}, domain.ErrReadingStale
	}
	if err := domain.ValidateReading(reading.GetMeasuredAt().AsTime(), reading.GetSolarKw(), reading.GetNetKw(), now); err != nil {
		return domain.Participant{}, err
	}
	participant.CapacityWH, err = domain.SlotCapacityWH(house.GetRatedSolarKw())
	if err != nil {
		return domain.Participant{}, err
	}
	return participant, nil
}

func (client *Client) listHouses(ctx context.Context, userID string) (*iotv1.ListHousesResponse, error) {
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	response, err := client.client.ListHouses(callCtx, &iotv1.ListHousesRequest{OwnerUserId: userID, PageSize: 2})
	if err != nil {
		return nil, mapRPCError(ctx, err, false)
	}
	return response, nil
}

func (client *Client) latestReading(ctx context.Context, userID, houseID string) (*iotv1.MeterReading, error) {
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	response, err := client.client.GetLatestReading(callCtx, &iotv1.GetLatestReadingRequest{
		HouseId: houseID, OwnerUserId: userID,
	})
	if err != nil {
		return nil, mapRPCError(ctx, err, true)
	}
	if response == nil {
		return nil, domain.ErrReadingStale
	}
	return response.GetReading(), nil
}

func mapRPCError(parent context.Context, err error, latestReading bool) error {
	if parent.Err() != nil && errors.Is(parent.Err(), context.Canceled) {
		return parent.Err()
	}
	switch status.Code(err) {
	case codes.NotFound:
		if latestReading {
			return domain.ErrReadingStale
		}
		return domain.ErrMeterNotRegistered
	case codes.InvalidArgument:
		return domain.ErrInternal
	default:
		return domain.ErrIoTUnavailable
	}
}
