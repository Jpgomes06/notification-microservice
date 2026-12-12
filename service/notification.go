package service

import (
	"context"
	"fmt"
	"time"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/inbound"
)

var (
	ErrNotificationDiscarded = inbound.ErrNotificationDiscarded
	ErrOptOutCheck           = inbound.ErrOptOutCheck
)

type (
	OptOutChecker interface {
		IsOptedOut(ctx context.Context, userID string) (bool, error)
	}

	NotificationRepository interface {
		Publish(ctx context.Context, notification domain.Notification) error
	}
)

type NotificationService struct {
	optOutChecker OptOutChecker
	repository    NotificationRepository
}

func NewNotificationService(optOutChecker OptOutChecker, repository NotificationRepository) *NotificationService {
	return &NotificationService{optOutChecker: optOutChecker, repository: repository}
}

func (s *NotificationService) Send(ctx context.Context, notification domain.Notification) error {
	if notification.ID == "" {
		id, err := domain.NewNotificationID()
		if err != nil {
			return err
		}
		notification.ID = id
	}
	notification.CreatedAt = time.Now().Format(time.RFC3339)
	if err := notification.Validate(); err != nil {
		return err
	}

	optedOut, err := s.optOutChecker.IsOptedOut(ctx, notification.UserID)
	if err != nil {
		return fmt.Errorf("%w for user %s: %v", ErrOptOutCheck, notification.UserID, err)
	}
	if optedOut {
		return ErrNotificationDiscarded
	}

	if err := s.repository.Publish(ctx, notification); err != nil {
		return fmt.Errorf("send notification: %w", err)
	}
	return nil
}
