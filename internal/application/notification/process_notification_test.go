package notification

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/outbound"
)

type idempotentRepository struct {
	records     map[string]bool
	claimTokens map[string]string
	saves       int
	active      bool
}

func (r *idempotentRepository) Claim(_ context.Context, notification domain.Notification) (outbound.NotificationClaim, error) {
	r.saves++
	if r.active {
		return outbound.NotificationClaim{Status: outbound.NotificationClaimActive}, nil
	}
	if r.records == nil {
		r.records = make(map[string]bool)
	}
	alreadySent, exists := r.records[notification.ID]
	if !exists {
		r.records[notification.ID] = false
	}
	if alreadySent {
		return outbound.NotificationClaim{Status: outbound.NotificationAlreadySent}, nil
	}
	if r.claimTokens == nil {
		r.claimTokens = make(map[string]string)
	}
	r.claimTokens[notification.ID] = "test-claim-token"
	return outbound.NotificationClaim{Status: outbound.NotificationClaimed, Token: r.claimTokens[notification.ID]}, nil
}

func (r *idempotentRepository) MarkSent(_ context.Context, notificationID, claimToken string) error {
	if r.claimTokens[notificationID] != claimToken {
		return errors.New("notification claim was lost")
	}
	r.records[notificationID] = true
	delete(r.claimTokens, notificationID)
	return nil
}

func (r *idempotentRepository) Release(_ context.Context, notificationID, claimToken string) error {
	if r.claimTokens[notificationID] != claimToken {
		return errors.New("notification claim was lost")
	}
	delete(r.claimTokens, notificationID)
	r.records[notificationID] = false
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

type leaseRepository struct {
	mu         sync.Mutex
	status     string
	claimToken string
	claimCount int
}

func (r *leaseRepository) Claim(_ context.Context, _ domain.Notification) (outbound.NotificationClaim, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.status == "sent" {
		return outbound.NotificationClaim{Status: outbound.NotificationAlreadySent}, nil
	}
	r.claimCount++
	r.status = "sending"
	r.claimToken = "lease-" + strconv.Itoa(r.claimCount)
	return outbound.NotificationClaim{Status: outbound.NotificationClaimed, Token: r.claimToken}, nil
}

func (r *leaseRepository) Release(_ context.Context, _ string, claimToken string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.status != "sending" || r.claimToken != claimToken {
		return errors.New("notification claim was lost")
	}
	r.status = "pending"
	r.claimToken = ""
	return nil
}

func (r *leaseRepository) MarkSent(_ context.Context, _ string, claimToken string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.status != "sending" || r.claimToken != claimToken {
		return errors.New("notification claim was lost")
	}
	r.status = "sent"
	r.claimToken = ""
	return nil
}

type controlledProvider struct {
	started   chan int
	results   [2]chan error
	mu        sync.Mutex
	callCount int
}

func (p *controlledProvider) Send(_ context.Context, _ domain.Notification) error {
	p.mu.Lock()
	call := p.callCount
	p.callCount++
	p.mu.Unlock()
	p.started <- call
	return <-p.results[call]
}

func TestProcessorStaleWorkerCannotReleaseOrMarkReclaimedLease(t *testing.T) {
	repository := &leaseRepository{}
	provider := &controlledProvider{
		started: make(chan int, 2),
		results: [2]chan error{make(chan error, 1), make(chan error, 1)},
	}
	processor := NewProcessor(repository, provider)
	notification := domain.Notification{ID: "event-lease", UserID: "user-123", Message: "Hello", Type: "email"}

	workerAResult := make(chan error, 1)
	go func() { workerAResult <- processor.Process(context.Background(), notification) }()
	if call := <-provider.started; call != 0 {
		t.Fatalf("Expected worker A to start first, got call %d", call)
	}

	workerBResult := make(chan error, 1)
	go func() { workerBResult <- processor.Process(context.Background(), notification) }()
	if call := <-provider.started; call != 1 {
		t.Fatalf("Expected worker B to reclaim second, got call %d", call)
	}

	provider.results[0] <- errors.New("worker A failed after its lease expired")
	if err := <-workerAResult; err == nil {
		t.Fatal("Expected stale worker A release to fail")
	}

	if err := repository.MarkSent(context.Background(), notification.ID, "lease-1"); err == nil {
		t.Fatal("Expected stale worker A mark-sent to fail")
	}
	repository.mu.Lock()
	if repository.status != "sending" || repository.claimToken != "lease-2" {
		t.Fatalf("Expected worker B's lease to remain active, got status=%q token=%q", repository.status, repository.claimToken)
	}
	repository.mu.Unlock()

	provider.results[1] <- nil
	if err := <-workerBResult; err != nil {
		t.Fatalf("Expected worker B to finish with its current lease, got: %v", err)
	}
	repository.mu.Lock()
	defer repository.mu.Unlock()
	if repository.status != "sent" {
		t.Fatalf("Expected worker B to mark the notification sent, got status=%q", repository.status)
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
