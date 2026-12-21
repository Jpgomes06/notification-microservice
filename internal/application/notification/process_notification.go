package notification

import (
	"context"
	"fmt"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/inbound"
	"notification-microservice/internal/ports/outbound"
)

var ErrNotificationClaimActive = fmt.Errorf("%w: notification claim is still active", inbound.ErrRetryable)

type Processor struct {
	repository outbound.NotificationRepository
	provider   outbound.NotificationProvider
}

func NewProcessor(repository outbound.NotificationRepository, provider outbound.NotificationProvider) *Processor {
	return &Processor{repository: repository, provider: provider}
}

func (p *Processor) Process(ctx context.Context, notification domain.Notification) error {
	claim, err := p.repository.Claim(ctx, notification)
	if err != nil {
		return fmt.Errorf("%w: claim notification: %w", inbound.ErrRetryable, err)
	}
	switch claim.Status {
	case outbound.NotificationAlreadySent:
		return nil
	case outbound.NotificationClaimActive:
		return ErrNotificationClaimActive
	case outbound.NotificationClaimed:
	default:
		return fmt.Errorf("%w: unexpected notification claim result %d", inbound.ErrRetryable, claim.Status)
	}
	if claim.Token == "" {
		return fmt.Errorf("%w: claimed notification has no claim token", inbound.ErrRetryable)
	}

	if err := p.provider.Send(ctx, notification); err != nil {
		if releaseErr := p.repository.Release(ctx, notification.ID, claim.Token); releaseErr != nil {
			return fmt.Errorf("%w: send notification: %w (release claim: %v)", inbound.ErrRetryable, err, releaseErr)
		}
		return fmt.Errorf("%w: send notification: %w", inbound.ErrRetryable, err)
	}
	if err := p.repository.MarkSent(ctx, notification.ID, claim.Token); err != nil {
		return fmt.Errorf("%w: mark notification as sent: %w", inbound.ErrRetryable, err)
	}

	return nil
}
