// Package events publishes submission events to Kafka for the streaming
// analytics pipeline.
package events

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"submission-api/internal/submission"
)

// CreatedEvent is the payload published when a new submission is stored.
//
// It deliberately excludes email and form data: the aggregation only needs
// identity, form, and time, and keeping personal data out of the stream limits
// its spread.
type CreatedEvent struct {
	SubmissionID int64     `json:"submission_id"`
	FormID       string    `json:"form_id"`
	CreatedAt    time.Time `json:"created_at"`
	CreatedAtMS  int64     `json:"created_at_ms"`
}

// KafkaPublisher publishes submission events to a Kafka topic.
type KafkaPublisher struct {
	client *kgo.Client
	topic  string
}

// NewKafkaPublisher builds a publisher. The Kafka client connects lazily, so
// this succeeds even if the broker is briefly unavailable; delivery failures
// are reported by PublishSubmissionCreated.
func NewKafkaPublisher(brokers []string, topic string) (*KafkaPublisher, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("at least one Kafka broker is required")
	}
	if topic == "" {
		return nil, fmt.Errorf("Kafka topic must not be empty")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.ClientID("submission-api"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
		kgo.RecordRetries(5),
		kgo.RecordDeliveryTimeout(5*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	return &KafkaPublisher{client: client, topic: topic}, nil
}

// PublishSubmissionCreated sends one event for a newly stored submission.
// Callers must not call it for duplicate submissions.
func (p *KafkaPublisher) PublishSubmissionCreated(ctx context.Context, sub submission.Submission) error {
	event := CreatedEvent{
		SubmissionID: sub.ID,
		FormID:       sub.FormID,
		CreatedAt:    sub.CreatedAt.UTC(),
		CreatedAtMS:  sub.CreatedAt.UnixMilli(),
	}

	value, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	// Keying by form_id keeps one form's events ordered within a partition.
	results := p.client.ProduceSync(ctx, &kgo.Record{
		Key:   []byte(sub.FormID),
		Value: value,
	})
	if err := results.FirstErr(); err != nil {
		return fmt.Errorf("produce to topic %q: %w", p.topic, err)
	}
	return nil
}

// Close flushes buffered records and closes the client.
func (p *KafkaPublisher) Close() {
	p.client.Close()
}
