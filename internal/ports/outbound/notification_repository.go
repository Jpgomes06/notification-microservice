package outbound

import (
	"context"
	"time"

	"notification-microservice/domain"
)

type NotificationClaimStatus int

const (
	NotificationClaimed NotificationClaimStatus = iota
	NotificationAlreadySent
	NotificationClaimActive
)

type NotificationClaim struct {
	Status       NotificationClaimStatus
	Token        string
	Notification domain.Notification
}

type NotificationRepository interface {
	Claim(ctx context.Context, notification domain.Notification) (NotificationClaim, error)
	Release(ctx context.Context, notificationID, claimToken string) error
	MarkSent(ctx context.Context, notificationID, claimToken string) error
}

type ScheduledNotificationRepository interface {
	Schedule(ctx context.Context, notification domain.Notification) error
	ClaimDue(ctx context.Context, now time.Time) (*NotificationClaim, error)
	Release(ctx context.Context, notificationID, claimToken string) error
	MarkSent(ctx context.Context, notificationID, claimToken string) error
}
