package inbound

import (
	"context"
	"errors"

	"notification-microservice/domain"
)

var ErrRetryable = errors.New("notification processing is retryable")

var (
	ErrNotificationDiscarded = errors.New("notification discarded: user opted out")
	ErrOptOutCheck           = errors.New("opt-out check failed")
)

type NotificationProcessor interface {
	Process(ctx context.Context, notification domain.Notification) error
}

type NotificationSender interface {
	Send(ctx context.Context, notification domain.Notification) error
}
