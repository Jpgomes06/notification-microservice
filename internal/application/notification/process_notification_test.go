package notification

import (
	"context"
	"errors"
	"testing"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/outbound"
)

type idempotentRepository struct {
	records map[string]bool
	saves   int
	active  bool
}

func (r *idempotentRepository) Save(_ context.Context, notification domain.Notification) (outbound.NotificationClaimResult, error) {
	r.saves++
	if r.active {
		return outbound.NotificationClaimActive, nil
	}
	if r.records == nil {
		r.records = make(map[string]bool)
	}
	alreadySent, exists := r.records[notification.ID]
	if !exists {
		r.records[notification.ID] = false
	}
	if alreadySent {
		return outbound.NotificationAlreadySent, nil
	}
	r.records[notification.ID] = false
	return outbound.NotificationClaimed, nil
}

func (r *idempotentRepository) MarkSent(_ context.Context, notificationID string) error {
	r.records[notificationID] = true
	return nil
}

func (r *idempotentRepository) Release(_ context.Context, notificationID string) error {
	delete(r.records, notificationID)
	return nil
}

type countingProvider struct {
	sends int
	ctx   context.Context
}

func (p *countingProvider) Send(ctx context.Context, _ domain.Notification) error {
	p.sends++
	p.ctx = ctx
	return nil
}

func TestProcessorProcessesSameNotificationOnce(t *testing.T) {
	repository := &idempotentRepository{}
	provider := &countingProvider{}
	processor := NewProcessor(repository, provider)
	notification := domain.Notification{
		ID:      "event-123",
		UserID:  "user-123",
		Message: "Hello",
		Type:    "email",
	}

	for i := 0; i < 2; i++ {
		if err := processor.Process(context.Background(), notification); err != nil {
			t.Fatalf("Process attempt %d returned error: %v", i+1, err)
		}
	}

	if repository.saves != 2 {
		t.Errorf("Expected two idempotent save checks, got %d", repository.saves)
	}
	if len(repository.records) != 1 {
		t.Errorf("Expected one persisted notification record, got %d", len(repository.records))
	}
	if provider.sends != 1 {
		t.Errorf("Expected one provider send, got %d", provider.sends)
	}
}

func TestProcessorRedeliveryWhileNotificationClaimIsActive(t *testing.T) {
	repository := &idempotentRepository{active: true}
	provider := &countingProvider{}
	processor := NewProcessor(repository, provider)
	notification := domain.Notification{ID: "event-active", UserID: "user-123", Message: "Hello", Type: "email"}

	err := processor.Process(context.Background(), notification)
	if !errors.Is(err, ErrNotificationClaimActive) {
		t.Fatalf("Expected active claim error, got: %v", err)
	}
	if provider.sends != 0 {
		t.Fatalf("Expected provider not to be called while claim is active, got %d calls", provider.sends)
	}
}

type failingProvider struct{ sends int }

func (p *failingProvider) Send(_ context.Context, _ domain.Notification) error {
	p.sends++
	if p.sends == 1 {
		return context.DeadlineExceeded
	}
	return nil
}

func TestProcessorPassesContextToProvider(t *testing.T) {
	type contextKey struct{}
	ctx := context.WithValue(context.Background(), contextKey{}, "trace-value")
	repository := &idempotentRepository{}
	provider := &countingProvider{}
	processor := NewProcessor(repository, provider)
	notification := domain.Notification{ID: "event-context", UserID: "user-123", Message: "Hello", Type: "email"}

	if err := processor.Process(ctx, notification); err != nil {
		t.Fatalf("Process returned error: %v", err)
	}
	if provider.ctx != ctx {
		t.Fatal("Expected provider to receive the same context passed to Process")
	}
	if got := provider.ctx.Value(contextKey{}); got != "trace-value" {
		t.Errorf("Expected context value to reach provider, got %v", got)
	}
}

func TestProcessorRetriesAfterProviderFailure(t *testing.T) {
	repository := &idempotentRepository{}
	provider := &failingProvider{}
	processor := NewProcessor(repository, provider)
	notification := domain.Notification{ID: "event-retry", UserID: "user-123", Message: "Hello", Type: "email"}

	if err := processor.Process(context.Background(), notification); err == nil {
		t.Fatal("Expected first send attempt to fail")
	}
	if err := processor.Process(context.Background(), notification); err != nil {
		t.Fatalf("Expected retry to succeed, got: %v", err)
	}
	if provider.sends != 2 {
		t.Errorf("Expected two provider attempts, got %d", provider.sends)
	}
}
