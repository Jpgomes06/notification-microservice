package outbound

import (
	"context"

	"notification-microservice/domain"
)

type NotificationRepository interface {
	Save(ctx context.Context, notification domain.Notification) (shouldSend bool, err error)
	Release(ctx context.Context, notificationID string) error
	MarkSent(ctx context.Context, notificationID string) error
}
