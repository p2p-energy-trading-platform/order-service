package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var ErrOrderStateLag = errors.New("order.state consumer did not catch up before the recovery deadline")

const orderStateReadinessPoll = 500 * time.Millisecond

// WaitForOrderStateCaughtUp waits until the configured consumer group has
// committed every stable order.state record, or until the supplied timeout.
func WaitForOrderStateCaughtUp(
	ctx context.Context,
	client *kgo.Client,
	topic string,
	group string,
	timeout time.Duration,
) error {
	if timeout <= 0 {
		return fmt.Errorf("readiness timeout must be positive")
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(orderStateReadinessPoll)
	defer ticker.Stop()

	for {
		caughtUp, err := orderStateCaughtUp(waitCtx, client, topic, group)
		if err != nil {
			if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
				return ErrOrderStateLag
			}
			return fmt.Errorf("check order.state consumer offsets: %w", err)
		}
		if caughtUp {
			return nil
		}

		select {
		case <-waitCtx.Done():
			if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
				return ErrOrderStateLag
			}
			return waitCtx.Err()
		case <-ticker.C:
		}
	}
}

func orderStateCaughtUp(
	ctx context.Context,
	client *kgo.Client,
	topic string,
	group string,
) (bool, error) {
	topicName := topic

	metadataResponse, err := client.Request(ctx, &kmsg.MetadataRequest{
		Version: 4,
		Topics: []kmsg.MetadataRequestTopic{
			{Topic: &topicName},
		},
	})
	if err != nil {
		return false, fmt.Errorf("request topic metadata: %w", err)
	}

	metadata, ok := metadataResponse.(*kmsg.MetadataResponse)
	if !ok {
		return false, fmt.Errorf("unexpected metadata response type %T", metadataResponse)
	}

	var partitions []int32
	foundTopic := false
	for _, metadataTopic := range metadata.Topics {
		if metadataTopic.Topic == nil || *metadataTopic.Topic != topic {
			continue
		}
		foundTopic = true
		if metadataTopic.ErrorCode != 0 {
			return false, fmt.Errorf("metadata for topic %q returned Kafka error code %d", topic, metadataTopic.ErrorCode)
		}
		for _, partition := range metadataTopic.Partitions {
			if partition.ErrorCode != 0 {
				return false, fmt.Errorf("metadata for topic %q partition %d returned Kafka error code %d", topic, partition.Partition, partition.ErrorCode)
			}
			partitions = append(partitions, partition.Partition)
		}
		break
	}
	if !foundTopic {
		return false, fmt.Errorf("kafka metadata did not contain topic %q", topic)
	}
	if len(partitions) == 0 {
		return false, fmt.Errorf("topic %q has no partitions", topic)
	}

	latestRequestPartitions := make([]kmsg.ListOffsetsRequestTopicPartition, 0, len(partitions))
	for _, partition := range partitions {
		latestRequestPartitions = append(latestRequestPartitions, kmsg.ListOffsetsRequestTopicPartition{
			Partition:          partition,
			CurrentLeaderEpoch: -1,
			Timestamp:          -1,
		})
	}

	latestResponse, err := client.Request(ctx, &kmsg.ListOffsetsRequest{
		Version:        2,
		ReplicaID:      -1,
		IsolationLevel: 1, // READ_COMMITTED: returns the last stable offset.
		Topics: []kmsg.ListOffsetsRequestTopic{
			{Topic: topic, Partitions: latestRequestPartitions},
		},
	})
	if err != nil {
		return false, fmt.Errorf("request latest read-committed offsets: %w", err)
	}

	latestOffsetsResponse, ok := latestResponse.(*kmsg.ListOffsetsResponse)
	if !ok {
		return false, fmt.Errorf("unexpected list-offsets response type %T", latestResponse)
	}

	latestOffsets := make(map[int32]int64, len(partitions))
	for _, responseTopic := range latestOffsetsResponse.Topics {
		if responseTopic.Topic != topic {
			continue
		}
		for _, partition := range responseTopic.Partitions {
			if partition.ErrorCode != 0 {
				return false, fmt.Errorf("latest offset for topic %q partition %d returned Kafka error code %d", topic, partition.Partition, partition.ErrorCode)
			}
			if partition.Offset < 0 {
				return false, fmt.Errorf("latest offset for topic %q partition %d is unavailable", topic, partition.Partition)
			}
			latestOffsets[partition.Partition] = partition.Offset
		}
	}

	committedResponse, err := client.Request(ctx, &kmsg.OffsetFetchRequest{
		Version: 8,
		Groups: []kmsg.OffsetFetchRequestGroup{
			{
				Group: group,
				Topics: []kmsg.OffsetFetchRequestGroupTopic{
					{Topic: topic, Partitions: partitions},
				},
			},
		},
		RequireStable: true,
	})
	if err != nil {
		return false, fmt.Errorf("request committed consumer offsets: %w", err)
	}

	committedOffsetsResponse, ok := committedResponse.(*kmsg.OffsetFetchResponse)
	if !ok {
		return false, fmt.Errorf("unexpected offset-fetch response type %T", committedResponse)
	}

	var committedGroup *kmsg.OffsetFetchResponseGroup
	for i := range committedOffsetsResponse.Groups {
		if committedOffsetsResponse.Groups[i].Group == group {
			committedGroup = &committedOffsetsResponse.Groups[i]
			break
		}
	}
	if committedGroup == nil {
		return false, fmt.Errorf("offset-fetch response did not contain consumer group %q", group)
	}
	if committedGroup.ErrorCode != 0 {
		return false, fmt.Errorf("offset-fetch for consumer group %q returned Kafka error code %d", group, committedGroup.ErrorCode)
	}

	committedOffsets := make(map[int32]int64, len(partitions))
	for _, responseTopic := range committedGroup.Topics {
		if responseTopic.Topic != topic {
			continue
		}
		for _, partition := range responseTopic.Partitions {
			if partition.ErrorCode != 0 {
				return false, fmt.Errorf("committed offset for topic %q partition %d returned Kafka error code %d", topic, partition.Partition, partition.ErrorCode)
			}
			committedOffsets[partition.Partition] = partition.Offset
		}
	}

	for _, partition := range partitions {
		latest, exists := latestOffsets[partition]
		if !exists {
			return false, fmt.Errorf("latest offset missing for topic %q partition %d", topic, partition)
		}
		committed, exists := committedOffsets[partition]
		if !exists {
			return false, fmt.Errorf("committed offset missing for group %q topic %q partition %d", group, topic, partition)
		}
		if !partitionOffsetsCaughtUp(committed, latest) {
			return false, nil
		}
	}

	return true, nil
}

// Kafka committed offsets represent the next record to consume. A group with
// no committed offset is caught up only when the partition has no stable data.
func partitionOffsetsCaughtUp(committed, latest int64) bool {
	if latest == 0 && committed < 0 {
		return true
	}
	return committed >= 0 && committed >= latest
}
