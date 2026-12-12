package outbound

import (
	"context"

	"notification-microservice/domain"
)

type NotificationProvider interface {
	Send(ctx context.Context, notification domain.Notification) error
}
