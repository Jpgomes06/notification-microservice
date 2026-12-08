package outbound

import (
	"context"

	"notification-microservice/domain"
)

type NotificationClaimResult int

const (
	NotificationClaimed NotificationClaimResult = iota
	NotificationAlreadySent
	NotificationClaimActive
)

type NotificationRepository interface {
	Save(ctx context.Context, notification domain.Notification) (NotificationClaimResult, error)
	Release(ctx context.Context, notificationID string) error
	MarkSent(ctx context.Context, notificationID string) error
}
