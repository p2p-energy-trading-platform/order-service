package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"order-service/internal/domain"
)

type UpdateRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       string
	Payload   []byte
}

// ApplyEngineUpdate commits the order, history, and SELL release together.
// A nonempty stage identifies a committed dead letter. The consumer can
// acknowledge the record only after this method returns without error.
func (r *OrderRepository) ApplyEngineUpdate(ctx context.Context, update domain.EngineOrderUpdate, record UpdateRecord) (stage string, err error) {
	for range maxTransactionAttempts {
		stage, err = r.applyEngineUpdateOnce(ctx, update, record)
		err = mapError(err)
		if !errors.Is(err, domain.ErrRetryableContention) {
			break
		}
	}
	return stage, err
}

func (r *OrderRepository) applyEngineUpdateOnce(ctx context.Context, update domain.EngineOrderUpdate, record UpdateRecord) (string, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	stage, err := applyEngineUpdate(ctx, tx, update, record)
	if err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	return stage, nil
}

func applyEngineUpdate(ctx context.Context, tx pgx.Tx, update domain.EngineOrderUpdate, record UpdateRecord) (string, error) {
	if err := update.Validate(); err != nil {
		return quarantineUpdate(ctx, tx, update, record, "VALIDATE", err.Error(), false)
	}
	inserted, err := tx.Exec(ctx, `
		INSERT INTO order_management_data.processed_events (event_id, source_topic)
		VALUES ($1, $2) ON CONFLICT (event_id) DO NOTHING`, update.EventID, record.Topic)
	if err != nil || inserted.RowsAffected() == 0 {
		return "", err
	}

	order, err := scanOrder(tx.QueryRow(ctx, selectOrder+` WHERE order_id = $1 FOR UPDATE`, update.OrderID))
	if errors.Is(err, pgx.ErrNoRows) {
		return quarantineUpdate(ctx, tx, update, record, "UNKNOWN_ORDER", "order does not exist", false)
	}
	if err != nil {
		return "", err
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
		return "", nil
	}
	nextStatus, transitionErr := order.EngineTransition(update)
	unchanged := nextStatus == order.Status && update.RemainingWH == order.RemainingQuantityWH
	if seq == order.MESequence {
		if transitionErr == nil && unchanged {
			return "", nil
		}
		return quarantineUpdate(ctx, tx, update, record, "APPLY", "engine sequence reused with different state", true)
	}
	if transitionErr != nil {
		stage := "APPLY"
		if order.Status.IsTerminal() {
			stage = "STALE_TERMINAL"
		}
		return quarantineUpdate(ctx, tx, update, record, stage, transitionErr.Error(), true)
	}
	if unchanged {
		_, err := tx.Exec(ctx, `UPDATE order_management_data.orders SET me_seq = $2 WHERE order_id = $1`, order.ID, seq)
		return "", err
	}

	previous := order.Status
	order.Status = nextStatus
	order.RemainingQuantityWH = update.RemainingWH
	return "", persistEngineUpdate(ctx, tx, order, previous, update)
}

func quarantineUpdate(ctx context.Context, tx pgx.Tx, update domain.EngineOrderUpdate, record UpdateRecord, stage, message string, flagOrder bool) (string, error) {
	if flagOrder {
		if _, err := tx.Exec(ctx, `
			UPDATE order_management_data.orders SET needs_reconciliation = TRUE WHERE order_id = $1`, update.OrderID); err != nil {
			return "", err
		}
	}
	payload := record.Payload
	if payload == nil {
		payload = []byte{}
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO order_management_data.consumer_dead_letters
			(topic, kafka_partition, kafka_offset, record_key, event_id, stage, error, payload)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING`,
		record.Topic, record.Partition, record.Offset, record.Key, update.EventID.String(), stage, message, payload)
	return stage, err
}

func persistEngineUpdate(ctx context.Context, tx pgx.Tx, order domain.Order, previous domain.Status, update domain.EngineOrderUpdate) error {
	result, err := tx.Exec(ctx, `
		UPDATE order_management_data.orders
		SET status = $2, remaining_quantity_wh = $3, status_reason = NULLIF($4, ''),
		    me_seq = $5, version = version + 1, updated_at = NOW(),
		    terminal_at = CASE WHEN $6::boolean THEN NOW() ELSE NULL END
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
	if quantity := order.UnusedSellEnergy(); quantity > 0 {
		return releaseEnergy(ctx, tx, order.ID, quantity)
	}
	return nil
}
