package domain

import (
	"crypto/sha256"
	"encoding/binary"
	"regexp"
	"time"

	"github.com/google/uuid"
)

const (
	QuantityStepWH = int64(100)
	MinQuantityWH  = int64(100)
	MaxQuantityWH  = int64(20_000)
	MinPrice       = int64(100)
	MaxPrice       = int64(100_000)
	SlotDuration   = 30 * time.Minute
	BookingHorizon = 24 * time.Hour
	MarketLifetime = 30 * time.Second
)

var idempotencyKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)

type Side string

const (
	SideBuy  Side = "BUY"
	SideSell Side = "SELL"
)

type OrderType string

const (
	OrderTypeLimit  OrderType = "LIMIT"
	OrderTypeMarket OrderType = "MARKET"
)

type Status string

const (
	StatusPending         Status = "PENDING"
	StatusOpen            Status = "OPEN"
	StatusPartiallyFilled Status = "PARTIALLY_FILLED"
	StatusCancelPending   Status = "CANCEL_PENDING"
	StatusFilled          Status = "FILLED"
	StatusCancelled       Status = "CANCELLED"
	StatusExpired         Status = "EXPIRED"
	StatusRejected        Status = "REJECTED"
)

type CreateOrderRequest struct {
	IdempotencyKey  string
	Side            Side
	OrderType       OrderType
	Price           int64
	QuantityWH      int64
	DeliveryStart   time.Time
	DeliveryEnd     time.Time
	CommandMetadata CommandMetadata
}

type CommandMetadata struct {
	RequestID   string
	Traceparent string
}

type Participant struct {
	HouseID    string
	MeterID    string
	GridID     string
	CapacityWH int64
}

type NewOrder struct {
	ID                 uuid.UUID
	UserID             string
	HouseID            string
	MeterID            string
	GridID             string
	Side               Side
	OrderType          OrderType
	Price              int64
	QuantityWH         int64
	DeliverySlotStart  time.Time
	DeliverySlotEnd    time.Time
	ExpiresAt          time.Time
	IdempotencyKey     string
	RequestFingerprint [sha256.Size]byte
	CapacityWH         int64
	CreatedAt          time.Time
	CommandMetadata    CommandMetadata
}

type Order struct {
	ID                  uuid.UUID
	UserID              string
	HouseID             string
	MeterID             string
	GridID              string
	Side                Side
	OrderType           OrderType
	Price               int64
	QuantityWH          int64
	RemainingQuantityWH int64
	DeliverySlotStart   time.Time
	DeliverySlotEnd     time.Time
	ExpiresAt           time.Time
	Status              Status
	StatusReason        string
	Version             int64
	MESequence          int64
	IdempotencyKey      string
	RequestFingerprint  [sha256.Size]byte
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

type OrderCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

func ValidateCreateOrder(request CreateOrderRequest, now time.Time) error {
	if !idempotencyKeyPattern.MatchString(request.IdempotencyKey) {
		if request.IdempotencyKey == "" {
			return ErrIdempotencyKeyRequired
		}
		return NewReasonValidationError(ReasonInvalidOrder, "idempotency_key", "must be 8-64 characters containing only letters, digits, underscore, or hyphen")
	}

	if request.Side != SideBuy && request.Side != SideSell {
		return NewValidationError("side", "must be BUY or SELL")
	}
	if request.OrderType != OrderTypeLimit && request.OrderType != OrderTypeMarket {
		return ErrOrderTypeNotSupported
	}
	if request.QuantityWH < MinQuantityWH || request.QuantityWH > MaxQuantityWH {
		return ErrQuantityOutOfRange
	}
	if request.QuantityWH%QuantityStepWH != 0 {
		return ErrQuantityPrecisionInvalid
	}
	if request.Price == 0 {
		return NewValidationError("price_per_kwh", "is required")
	}
	if request.Price < MinPrice || request.Price > MaxPrice {
		return ErrPriceOutOfRange
	}
	if request.DeliveryStart.Location() != time.UTC || !request.DeliveryStart.Equal(request.DeliveryStart.Truncate(SlotDuration)) {
		return ErrSlotInvalid
	}
	if request.DeliveryEnd.IsZero() {
		request.DeliveryEnd = request.DeliveryStart.Add(SlotDuration)
	}
	if !request.DeliveryEnd.Equal(request.DeliveryStart.Add(SlotDuration)) {
		return ErrSlotInvalid
	}
	if !now.Before(request.DeliveryStart) {
		return ErrOrderSlotExpired
	}
	if request.DeliveryStart.After(now.Add(BookingHorizon)) {
		return ErrSlotTooFar
	}
	return nil
}

func NormalizeCreateOrder(request CreateOrderRequest) CreateOrderRequest {
	request.DeliveryStart = request.DeliveryStart.UTC()
	if request.DeliveryEnd.IsZero() {
		request.DeliveryEnd = request.DeliveryStart.Add(SlotDuration)
	} else {
		request.DeliveryEnd = request.DeliveryEnd.UTC()
	}
	return request
}

func RequestFingerprint(request CreateOrderRequest) [sha256.Size]byte {
	request = NormalizeCreateOrder(request)
	buffer := make([]byte, 0, 64)
	buffer = appendField(buffer, string(request.Side))
	buffer = appendField(buffer, string(request.OrderType))
	buffer = binary.BigEndian.AppendUint64(buffer, uint64(request.Price))
	buffer = binary.BigEndian.AppendUint64(buffer, uint64(request.QuantityWH))
	buffer = binary.BigEndian.AppendUint64(buffer, uint64(request.DeliveryStart.UnixNano()))
	return sha256.Sum256(buffer)
}

func NewPendingOrder(userID string, request CreateOrderRequest, participant Participant, now time.Time) NewOrder {
	request = NormalizeCreateOrder(request)
	expiresAt := request.DeliveryEnd
	if request.OrderType == OrderTypeMarket {
		marketExpiry := now.Add(MarketLifetime)
		if marketExpiry.Before(expiresAt) {
			expiresAt = marketExpiry
		}
	}
	return NewOrder{
		ID:     uuid.New(),
		UserID: userID, HouseID: participant.HouseID, MeterID: participant.MeterID, GridID: participant.GridID,
		Side: request.Side, OrderType: request.OrderType, Price: request.Price, QuantityWH: request.QuantityWH,
		DeliverySlotStart: request.DeliveryStart, DeliverySlotEnd: request.DeliveryEnd, ExpiresAt: expiresAt,
		IdempotencyKey: request.IdempotencyKey, RequestFingerprint: RequestFingerprint(request),
		CapacityWH: participant.CapacityWH, CreatedAt: now.UTC(), CommandMetadata: request.CommandMetadata,
	}
}

func appendField(dst []byte, value string) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(value)))
	return append(dst, value...)
}
