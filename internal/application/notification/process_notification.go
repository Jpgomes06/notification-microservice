package notification

import (
	"context"
	"errors"
	"fmt"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/outbound"
)

var ErrNotificationClaimActive = errors.New("notification claim is still active")

type Processor struct {
	repository outbound.NotificationRepository
	provider   outbound.NotificationProvider
}

func NewProcessor(repository outbound.NotificationRepository, provider outbound.NotificationProvider) *Processor {
	return &Processor{repository: repository, provider: provider}
}

func (p *Processor) Process(ctx context.Context, notification domain.Notification) error {
	claimResult, err := p.repository.Save(ctx, notification)
	if err != nil {
		return fmt.Errorf("save notification: %w", err)
	}
	switch claimResult {
	case outbound.NotificationAlreadySent:
		return nil
	case outbound.NotificationClaimActive:
		return ErrNotificationClaimActive
	case outbound.NotificationClaimed:
	default:
		return fmt.Errorf("save notification: unexpected claim result %d", claimResult)
	}

	if err := p.provider.Send(ctx, notification); err != nil {
		if releaseErr := p.repository.Release(ctx, notification.ID); releaseErr != nil {
			return fmt.Errorf("send notification: %w (release claim: %v)", err, releaseErr)
		}
		return fmt.Errorf("send notification: %w", err)
	}
	if err := p.repository.MarkSent(ctx, notification.ID); err != nil {
		return fmt.Errorf("mark notification as sent: %w", err)
	}

	return nil
}
