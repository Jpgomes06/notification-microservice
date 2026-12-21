package repository

import (
	"context"
	"fmt"

	"notification-microservice/domain"
)

type NotificationPublisher interface {
	PublishNotification(ctx context.Context, notification domain.Notification) error
}

type NotificationRepository struct {
	publisher NotificationPublisher
}

func NewNotificationRepository(publisher NotificationPublisher) *NotificationRepository {
	return &NotificationRepository{publisher: publisher}
}

func (r *NotificationRepository) Publish(ctx context.Context, notification domain.Notification) error {
	if err := r.publisher.PublishNotification(ctx, notification); err != nil {
		return fmt.Errorf("publish notification: %w", err)
	}
	return nil
}
