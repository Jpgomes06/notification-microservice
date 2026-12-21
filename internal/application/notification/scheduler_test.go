package notification

import (
	"context"
	"errors"
	"testing"
	"time"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/outbound"
)

type scheduledNotificationRepositoryFake struct {
	claims       []*outbound.NotificationClaim
	markedTokens []string
	released     []string
}

func (r *scheduledNotificationRepositoryFake) Schedule(context.Context, domain.Notification) error {
	return nil
}

func (r *scheduledNotificationRepositoryFake) ClaimDue(context.Context, time.Time) (*outbound.NotificationClaim, error) {
	if len(r.claims) == 0 {
		return nil, nil
	}
	claim := r.claims[0]
	r.claims = r.claims[1:]
	return claim, nil
}

func (r *scheduledNotificationRepositoryFake) Claim(context.Context, domain.Notification) (outbound.NotificationClaim, error) {
	return outbound.NotificationClaim{}, errors.New("not used in scheduler test")
}

func (r *scheduledNotificationRepositoryFake) Release(_ context.Context, _ string, token string) error {
	r.released = append(r.released, token)
	return nil
}

func (r *scheduledNotificationRepositoryFake) MarkSent(_ context.Context, _ string, token string) error {
	r.markedTokens = append(r.markedTokens, token)
	return nil
}

func TestSchedulerSendsDueNotificationAndMarksItSent(t *testing.T) {
	repository := &scheduledNotificationRepositoryFake{
		claims: []*outbound.NotificationClaim{{
			Status: outbound.NotificationClaimed,
			Token:  "claim-token",
			Notification: domain.Notification{
				ID: "scheduled-123", UserID: "user-123", Message: "Hello", Type: "email",
				ScheduledAt: time.Now().Add(-time.Second).Format(time.RFC3339),
			},
		}},
	}
	provider := &countingProvider{}
	scheduler := NewScheduler(repository, provider)

	scheduler.processDue(context.Background())

	if provider.sends != 1 {
		t.Fatalf("Expected provider to send once, got %d sends", provider.sends)
	}
	if len(repository.markedTokens) != 1 || repository.markedTokens[0] != "claim-token" {
		t.Fatalf("Expected scheduler to mark sent with claim token, got %v", repository.markedTokens)
	}
	if len(repository.released) != 0 {
		t.Fatalf("Expected no claim release after successful send, got %v", repository.released)
	}
}
