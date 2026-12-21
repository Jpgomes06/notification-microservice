package notification

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"

	"notification-microservice/internal/ports/outbound"
)

const scheduledNotificationPollInterval = 5 * time.Second

type Scheduler struct {
	repository outbound.ScheduledNotificationRepository
	provider   outbound.NotificationProvider
	interval   time.Duration
}

func NewScheduler(repository outbound.ScheduledNotificationRepository, provider outbound.NotificationProvider) *Scheduler {
	return &Scheduler{repository: repository, provider: provider, interval: scheduledNotificationPollInterval}
}

func (s *Scheduler) Run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	s.processDue(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.processDue(ctx)
		}
	}
}

func (s *Scheduler) processDue(ctx context.Context) {
	for ctx.Err() == nil {
		claim, err := s.repository.ClaimDue(ctx, time.Now())
		if err != nil {
			logrus.Errorf("Failed to claim scheduled notification: %v", err)
			return
		}
		if claim == nil {
			return
		}

		if err := s.provider.Send(ctx, claim.Notification); err != nil {
			if releaseErr := s.repository.Release(ctx, claim.Notification.ID, claim.Token); releaseErr != nil {
				logrus.Errorf("Failed to release scheduled notification claim: %v", releaseErr)
			}
			logrus.Errorf("Failed to send scheduled notification: %v", err)
			return
		}
		if err := s.repository.MarkSent(ctx, claim.Notification.ID, claim.Token); err != nil {
			logrus.Errorf("Failed to mark scheduled notification as sent: %v", err)
			return
		}
	}
}
