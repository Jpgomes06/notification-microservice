package repository_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"notification-microservice/domain"
	rabbitmqadapter "notification-microservice/internal/adapters/inbound/rabbitmq"
	"notification-microservice/internal/ports/inbound"
)

type mockNotificationSaver struct {
	saved []domain.Notification
	err   error
}

type mockProcessor struct {
	save func(context.Context, domain.Notification) error
}

type mockAcknowledger struct {
	ackCount     int
	nackCount    int
	nackRequeue  bool
	nackMultiple bool
}

type mockRetryScheduler struct {
	messages [][]byte
	err      error
}

func (m *mockRetryScheduler) ScheduleRetry(message []byte) error {
	if m.err != nil {
		return m.err
	}
	m.messages = append(m.messages, append([]byte(nil), message...))
	return nil
}

func (m *mockAcknowledger) Ack(uint64, bool) error {
	m.ackCount++
	return nil
}

func (m *mockAcknowledger) Nack(_ uint64, multiple, requeue bool) error {
	m.nackCount++
	m.nackMultiple = multiple
	m.nackRequeue = requeue
	return nil
}

func (m *mockAcknowledger) Reject(uint64, bool) error { return nil }

func (m mockProcessor) Process(ctx context.Context, notification domain.Notification) error {
	return m.save(ctx, notification)
}

func (m *mockNotificationSaver) Save(ctx context.Context, notification domain.Notification) error {
	if m.err != nil {
		return m.err
	}
	m.saved = append(m.saved, notification)
	return nil
}

func TestConsumer_ProcessMessage_Success(t *testing.T) {
	mockSaver := &mockNotificationSaver{}
	c := rabbitmqadapter.NewConsumer(mockProcessor{save: mockSaver.Save}, nil, nil)

	notification := domain.Notification{
		ID:        "event-123",
		UserID:    "user-123",
		Message:   "Test notification",
		Type:      "email",
		CreatedAt: time.Now().Format(time.RFC3339),
	}
	body, err := json.Marshal(notification)
	if err != nil {
		t.Fatalf("Failed to marshal notification: %v", err)
	}

	msg := amqp.Delivery{
		Body: body,
	}

	err = c.ProcessMessage(context.Background(), msg)
	if err != nil {
		t.Fatalf("Expected no error, got: %v", err)
	}

	if len(mockSaver.saved) != 1 {
		t.Fatalf("Expected 1 saved notification, got: %d", len(mockSaver.saved))
	}

	saved := mockSaver.saved[0]
	if saved.UserID != notification.UserID || saved.Message != notification.Message || saved.Type != notification.Type {
		t.Errorf("Saved notification mismatch: %+v vs %+v", saved, notification)
	}
}

func TestConsumer_ProcessMessage_InvalidJSON(t *testing.T) {
	mockSaver := &mockNotificationSaver{}
	c := rabbitmqadapter.NewConsumer(mockProcessor{save: mockSaver.Save}, nil, nil)

	msg := amqp.Delivery{
		Body: []byte("invalid json"),
	}

	err := c.ProcessMessage(context.Background(), msg)
	if !errors.Is(err, domain.ErrInvalidPayload) {
		t.Fatalf("Expected ErrInvalidPayload, got: %v", err)
	}

	if len(mockSaver.saved) != 0 {
		t.Fatalf("Expected 0 saved notifications, got: %d", len(mockSaver.saved))
	}
}

func TestConsumer_ProcessMessage_InvalidNotification(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "required field is empty", body: `{"notification_id":"event-123","user_id":"","message":"Olá","type":"email","created_at":"2026-12-02T10:00:00Z"}`},
		{name: "unsupported type", body: `{"notification_id":"event-123","user_id":"user-123","message":"Olá","type":"fax","created_at":"2026-12-02T10:00:00Z"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			processorCalled := false
			c := rabbitmqadapter.NewConsumer(mockProcessor{save: func(context.Context, domain.Notification) error {
				processorCalled = true
				return nil
			}}, nil, nil)

			err := c.ProcessMessage(context.Background(), amqp.Delivery{Body: []byte(tt.body)})
			if !errors.Is(err, domain.ErrInvalidPayload) {
				t.Fatalf("Expected ErrInvalidPayload, got: %v", err)
			}
			if processorCalled {
				t.Fatal("Expected processor not to be called for invalid notification")
			}
		})
	}
}

func TestConsumer_ProcessMessage_SaverError(t *testing.T) {
	mockSaver := &mockNotificationSaver{
		err: errors.New("database connection failed"),
	}
	c := rabbitmqadapter.NewConsumer(mockProcessor{save: mockSaver.Save}, nil, nil)

	notification := domain.Notification{
		ID:        "event-999",
		UserID:    "user-999",
		Message:   "Fail test",
		Type:      "push",
		CreatedAt: time.Now().Format(time.RFC3339),
	}
	body, _ := json.Marshal(notification)

	msg := amqp.Delivery{
		Body: body,
	}

	err := c.ProcessMessage(context.Background(), msg)
	if err == nil {
		t.Fatal("Expected error from saver, got nil")
	}
}

func TestConsumer_HandleDeliveryRetryBehavior(t *testing.T) {
	tests := []struct {
		name         string
		body         []byte
		processorErr error
		wantAck      int
		wantNack     int
		wantRequeue  bool
		wantRetry    bool
	}{
		{
			name:        "invalid payload is discarded",
			body:        []byte("invalid json"),
			wantNack:    1,
			wantRequeue: false,
		},
		{
			name:         "processing failure is scheduled for delayed retry",
			body:         []byte(`{"notification_id":"event-123","user_id":"user-123","message":"Hello","type":"email","created_at":"2026-12-02T10:00:00Z"}`),
			processorErr: fmt.Errorf("%w: notification claim is still active", inbound.ErrRetryable),
			wantAck:      1,
			wantRetry:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			acknowledger := &mockAcknowledger{}
			deliveries := make(chan amqp.Delivery, 1)
			deliveries <- amqp.Delivery{Acknowledger: acknowledger, Body: tt.body}
			close(deliveries)

			processor := mockProcessor{save: func(context.Context, domain.Notification) error {
				return tt.processorErr
			}}
			retryScheduler := &mockRetryScheduler{}
			consumer := rabbitmqadapter.NewConsumer(processor, deliveries, retryScheduler)
			if err := consumer.Start(context.Background()); !errors.Is(err, rabbitmqadapter.ErrDeliveriesClosed) {
				t.Fatalf("Expected ErrDeliveriesClosed after processing delivery, got: %v", err)
			}

			if acknowledger.nackCount != tt.wantNack {
				t.Fatalf("Expected Nack count %d, got %d", tt.wantNack, acknowledger.nackCount)
			}
			if acknowledger.nackRequeue != tt.wantRequeue {
				t.Errorf("Expected requeue=%t, got %t", tt.wantRequeue, acknowledger.nackRequeue)
			}
			if acknowledger.nackMultiple {
				t.Error("Expected Nack multiple=false")
			}
			if got := len(retryScheduler.messages); (got == 1) != tt.wantRetry {
				t.Errorf("Expected scheduled retry=%t, got %d scheduled messages", tt.wantRetry, got)
			}
			if acknowledger.ackCount != tt.wantAck {
				t.Errorf("Expected Ack count %d, got %d", tt.wantAck, acknowledger.ackCount)
			}
		})
	}
}

func TestConsumer_Start_ReturnsErrorWhenDeliveriesClose(t *testing.T) {
	deliveries := make(chan amqp.Delivery)
	close(deliveries)
	consumer := rabbitmqadapter.NewConsumer(mockProcessor{save: func(context.Context, domain.Notification) error {
		return nil
	}}, deliveries, nil)

	err := consumer.Start(context.Background())
	if !errors.Is(err, rabbitmqadapter.ErrDeliveriesClosed) {
		t.Fatalf("Expected ErrDeliveriesClosed, got: %v", err)
	}
}

func TestConsumer_StartReturnsNilWhenContextIsCanceled(t *testing.T) {
	deliveries := make(chan amqp.Delivery)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	consumer := rabbitmqadapter.NewConsumer(mockProcessor{save: func(context.Context, domain.Notification) error {
		return nil
	}}, deliveries, nil)
	if err := consumer.Start(ctx); err != nil {
		t.Fatalf("Expected nil after context cancellation, got: %v", err)
	}
}
