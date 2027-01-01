package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"order-service/internal/domain"
)

type UpdateRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       string
	Payload   []byte
}

// UpdateOutcome describes what one committed engine update did.
type UpdateOutcome struct {
	Stage   string        // dead letter stage, if quarantined
	Applied domain.Status // new status, if the order changed
	Ignored string        // duplicate, stale or echo
	Flagged bool          // the order was newly marked needs_reconciliation
}

// ApplyEngineUpdate commits the order, history, and SELL release together.
// A nonempty stage identifies a committed dead letter. The consumer can
// acknowledge the record only after this method returns without error.
func (r *OrderRepository) ApplyEngineUpdate(ctx context.Context, update domain.EngineOrderUpdate, record UpdateRecord) (string, error) {
	outcome, err := r.ApplyEngineUpdateOutcome(ctx, update, record)
	return outcome.Stage, err
}

// ApplyEngineUpdateOutcome is ApplyEngineUpdate with details for metrics.
func (r *OrderRepository) ApplyEngineUpdateOutcome(ctx context.Context, update domain.EngineOrderUpdate, record UpdateRecord) (outcome UpdateOutcome, err error) {
	for range maxTransactionAttempts {
		outcome, err = r.applyEngineUpdateOnce(ctx, update, record)
		err = mapError(err)
		if !errors.Is(err, domain.ErrRetryableContention) {
			break
		}
	}
	return outcome, err
}

func (r *OrderRepository) applyEngineUpdateOnce(ctx context.Context, update domain.EngineOrderUpdate, record UpdateRecord) (UpdateOutcome, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return UpdateOutcome{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	outcome, err := applyEngineUpdate(ctx, tx, update, record)
	if err != nil {
		return UpdateOutcome{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return UpdateOutcome{}, err
	}
	return outcome, nil
}

func applyEngineUpdate(ctx context.Context, tx pgx.Tx, update domain.EngineOrderUpdate, record UpdateRecord) (UpdateOutcome, error) {
	if err := update.Validate(); err != nil {
		return quarantineUpdate(ctx, tx, update, record, "VALIDATE", err.Error(), false)
	}
	inserted, err := tx.Exec(ctx, `
		INSERT INTO order_management_data.processed_events (event_id, source_topic)
		VALUES ($1, $2) ON CONFLICT (event_id) DO NOTHING`, update.EventID, record.Topic)
	if err != nil {
		return UpdateOutcome{}, err
	}
	if inserted.RowsAffected() == 0 {
		return UpdateOutcome{Ignored: "duplicate"}, nil
	}

	order, err := scanOrder(tx.QueryRow(ctx, selectOrder+` WHERE order_id = $1 FOR UPDATE`, update.OrderID))
	if errors.Is(err, pgx.ErrNoRows) {
		return quarantineUpdate(ctx, tx, update, record, "UNKNOWN_ORDER", "order does not exist", false)
	}
	if err != nil {
		return UpdateOutcome{}, err
	}
	if update.UserID.String() != order.UserID {
		return quarantineUpdate(ctx, tx, update, record, "VALIDATE", "engine user does not match order owner", false)
	}
	if update.Reason == "UNKNOWN_ORDER" {
		return quarantineUpdate(ctx, tx, update, record, "UNKNOWN_ORDER", "engine does not recognize order", true)
	}
	if err := update.ValidateQuantity(order.QuantityWH); err != nil {
		return quarantineUpdate(ctx, tx, update, record, "VALIDATE", err.Error(), false)
	}

	seq := int64(update.Sequence)
	if seq < order.MESequence {
		return UpdateOutcome{Ignored: "stale"}, nil
	}
	if seq == order.MESequence {
		statusMatches := update.Status == order.Status
		if order.Status == domain.StatusCancelPending && order.OrderType == domain.OrderTypeLimit {
			statusMatches = update.Status == domain.StatusOpen || update.Status == domain.StatusPartiallyFilled
		}
		if statusMatches && update.RemainingWH == order.RemainingQuantityWH {
			return UpdateOutcome{Ignored: "echo"}, nil
		}
		return quarantineUpdate(ctx, tx, update, record, "APPLY", "engine sequence reused with different state", true)
	}
	nextStatus, transitionErr := order.EngineTransition(update)
	if transitionErr != nil {
		stage := "APPLY"
		if order.Status.IsTerminal() {
			stage = "STALE_TERMINAL"
		}
		return quarantineUpdate(ctx, tx, update, record, stage, transitionErr.Error(), true)
	}
	if nextStatus == order.Status && update.RemainingWH == order.RemainingQuantityWH {
		_, err := tx.Exec(ctx, `UPDATE order_management_data.orders SET me_seq = $2 WHERE order_id = $1`, order.ID, seq)
		return UpdateOutcome{Ignored: "echo"}, err
	}

	previous := order.Status
	order.Status = nextStatus
	order.RemainingQuantityWH = update.RemainingWH
	return UpdateOutcome{Applied: nextStatus}, persistEngineUpdate(ctx, tx, order, previous, update)
}

func quarantineUpdate(ctx context.Context, tx pgx.Tx, update domain.EngineOrderUpdate, record UpdateRecord, stage, message string, flagOrder bool) (UpdateOutcome, error) {
	outcome := UpdateOutcome{Stage: stage}
	if flagOrder {
		result, err := tx.Exec(ctx, `
			UPDATE order_management_data.orders SET needs_reconciliation = TRUE
			WHERE order_id = $1 AND needs_reconciliation = FALSE`, update.OrderID)
		if err != nil {
			return UpdateOutcome{}, err
		}
		outcome.Flagged = result.RowsAffected() == 1
	}
	return outcome, insertUpdateDeadLetter(ctx, tx, record, update.EventID.String(), stage, message)
}

func (r *OrderRepository) DeadLetterUpdate(ctx context.Context, record UpdateRecord, eventID, stage string, cause error) error {
	return mapError(insertUpdateDeadLetter(ctx, r.pool, record, eventID, stage, cause.Error()))
}

type deadLetterWriter interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func insertUpdateDeadLetter(ctx context.Context, writer deadLetterWriter, record UpdateRecord, eventID, stage, message string) error {
	payload := record.Payload
	if payload == nil {
		payload = []byte{}
	}
	_, err := writer.Exec(ctx, `
		INSERT INTO order_management_data.consumer_dead_letters
			(topic, kafka_partition, kafka_offset, record_key, event_id, stage, error, payload)
		VALUES ($1, $2, $3, NULLIF($4, ''), NULLIF($5, ''), $6, $7, $8)
		ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING`,
		record.Topic, record.Partition, record.Offset, deadLetterText(record.Key), deadLetterText(eventID), stage, deadLetterText(message), payload)
	return err
}

func deadLetterText(value string) string {
	// Kafka keys can contain arbitrary bytes. PostgreSQL TEXT cannot store
	// invalid UTF-8 or NUL. The original protobuf bytes stay in payload.
	return strings.ReplaceAll(strings.ToValidUTF8(value, "\uFFFD"), "\x00", "\uFFFD")
}

func (r *OrderRepository) PruneProcessedUpdates(ctx context.Context, limit int) (int64, error) {
	result, err := r.pool.Exec(ctx, `
		WITH expired AS (
			SELECT event_id FROM order_management_data.processed_events
			WHERE processed_at < NOW() - INTERVAL '7 days'
			ORDER BY processed_at
			LIMIT $1 FOR UPDATE SKIP LOCKED
		)
		DELETE FROM order_management_data.processed_events e
		USING expired WHERE e.event_id = expired.event_id`, limit)
	return result.RowsAffected(), mapError(err)
}

func persistEngineUpdate(ctx context.Context, tx pgx.Tx, order domain.Order, previous domain.Status, update domain.EngineOrderUpdate) error {
	result, err := tx.Exec(ctx, `
		UPDATE order_management_data.orders
		SET status = $2, remaining_quantity_wh = $3, status_reason = NULLIF($4, ''),
		    me_seq = $5, version = version + 1, updated_at = statement_timestamp(),
		    terminal_at = CASE WHEN $6::boolean THEN statement_timestamp() ELSE NULL END
		WHERE order_id = $1 AND version = $7`,
		order.ID, order.Status, order.RemainingQuantityWH, update.Reason,
		int64(update.Sequence), order.Status.IsTerminal(), order.Version)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return fmt.Errorf("order version changed while applying engine update: %w", domain.ErrRetryableContention)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO order_management_data.order_status_history
			(order_id, from_status, to_status, source, event_id, me_seq, remaining_quantity_wh, reason, engine_updated_at)
		VALUES ($1, $2, $3, 'ME', $4, $5, $6, NULLIF($7, ''), $8)`,
		order.ID, previous, order.Status, update.EventID, int64(update.Sequence),
		order.RemainingQuantityWH, update.Reason, update.UpdatedAt)
	if err != nil {
		return err
	}
	if order.Side == domain.SideBuy && order.Status.IsTerminal() {
		_, err = tx.Exec(ctx, `UPDATE order_management_data.billing_reservations
			SET release_after = NOW() WHERE order_id = $1 AND confirmed AND released_at IS NULL`, order.ID)
		return err
	}
	if quantity := order.UnusedSellEnergy(); quantity > 0 {
		return releaseEnergy(ctx, tx, order.ID, quantity)
	}
	return nil
}
