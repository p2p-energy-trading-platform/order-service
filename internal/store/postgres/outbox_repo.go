package postgres

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"order-service/internal/domain"
)

type OutboxRepository struct {
	pool *pgxpool.Pool
}

func NewOutboxRepository(pool *pgxpool.Pool) *OutboxRepository {
	return &OutboxRepository{pool: pool}
}

type OutboxEvent struct {
	ID          int64
	EventID     string
	Topic       string
	Key         string
	MessageType string
	Payload     []byte
	Attempts    int
	RequestID   string
	Traceparent string
}

func insertOutbox(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, eventID, topic, messageType string, payload []byte, meta domain.CommandMetadata) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO order_management_data.outbox_events
			(event_id, aggregate_id, topic, record_key, message_type, payload, request_id, traceparent)
		VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7, ''), NULLIF($8, ''))`,
		eventID, orderID, topic, orderID.String(), messageType, payload, meta.RequestID, meta.Traceparent)
	return err
}

// Claim leases only the first unpublished command of each order. token is
// unique to this claim, including when the same process reclaims a row.
func (r *OutboxRepository) Claim(ctx context.Context, token string, limit int) ([]OutboxEvent, error) {
	rows, err := r.pool.Query(ctx, `
		WITH picked AS (
			SELECT e.id FROM order_management_data.outbox_events e
			WHERE e.published_at IS NULL AND e.next_attempt_at <= NOW()
			  AND (e.locked_until IS NULL OR e.locked_until <= NOW())
			  AND NOT EXISTS (
				SELECT 1 FROM order_management_data.outbox_events p
				WHERE p.aggregate_id = e.aggregate_id AND p.id < e.id AND p.published_at IS NULL
			  )
			ORDER BY e.id
			LIMIT $1
			FOR UPDATE OF e SKIP LOCKED
		)
		UPDATE order_management_data.outbox_events e
		SET locked_by = $2, locked_until = NOW() + INTERVAL '30 seconds', attempts = e.attempts + 1
		FROM picked WHERE e.id = picked.id
		RETURNING e.id, e.event_id::text, e.topic, e.record_key, e.message_type,
			e.payload, e.attempts, COALESCE(e.request_id, ''), COALESCE(e.traceparent, '')`, limit, token)
	if err != nil {
		return nil, mapError(err)
	}
	events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[OutboxEvent])
	return events, mapError(err)
}

func (r *OutboxRepository) MarkPublished(ctx context.Context, id int64, token string) (bool, error) {
	result, err := r.pool.Exec(ctx, `
		UPDATE order_management_data.outbox_events
		SET published_at = NOW(), locked_by = NULL, locked_until = NULL, last_error = NULL
		WHERE id = $1 AND locked_by = $2 AND published_at IS NULL`, id, token)
	return result.RowsAffected() == 1, mapError(err)
}

func (r *OutboxRepository) Retry(ctx context.Context, id int64, token string, delay time.Duration, cause error) (bool, error) {
	result, err := r.pool.Exec(ctx, `
		UPDATE order_management_data.outbox_events
		SET next_attempt_at = NOW() + $3::integer * INTERVAL '1 second',
		    last_error = LEFT($4, 1000), locked_by = NULL, locked_until = NULL
		WHERE id = $1 AND locked_by = $2 AND published_at IS NULL`, id, token, int(delay/time.Second), cause.Error())
	return result.RowsAffected() == 1, mapError(err)
}

func (r *OutboxRepository) HasOldUnpublished(ctx context.Context) (old bool, err error) {
	err = r.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM order_management_data.outbox_events
			WHERE published_at IS NULL AND created_at <= NOW() - INTERVAL '30 seconds'
		)`).Scan(&old)
	return old, mapError(err)
}
