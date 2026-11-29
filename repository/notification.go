package repository

import (
	"encoding/json"
	"fmt"
)

type NotificationPublisher interface {
	PublishNotification(message []byte) error
}

type NotificationRepository struct {
	publisher NotificationPublisher
}

func NewNotificationRepository(publisher NotificationPublisher) *NotificationRepository {
	return &NotificationRepository{publisher: publisher}
}

func (r *NotificationRepository) Publish(notification any) error {
	message, err := json.Marshal(notification)
	if err != nil {
		return fmt.Errorf("encode notification: %w", err)
	}

	if err := r.publisher.PublishNotification(message); err != nil {
		return fmt.Errorf("publish notification: %w", err)
	}
	return nil
}
