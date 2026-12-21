package domain

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/go-playground/validator/v10"
)

var ErrInvalidPayload = errors.New("invalid notification payload")

var notificationValidator = validator.New()

type Notification struct {
	ID          string `json:"notification_id" validate:"required"`
	UserID      string `json:"user_id" validate:"required"`
	Message     string `json:"message" validate:"required"`
	Type        string `json:"type" validate:"required,oneof=web push sms email"`
	CreatedAt   string `json:"created_at" validate:"required"`
	ScheduledAt string `json:"scheduled_at,omitempty"`
}

func NewNotificationID() (string, error) {
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return "", fmt.Errorf("generate notification id: %w", err)
	}
	return hex.EncodeToString(id), nil
}

func (n Notification) Validate() error {
	if err := notificationValidator.Struct(n); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	if n.ScheduledAt != "" {
		scheduledAt, err := time.Parse(time.RFC3339, n.ScheduledAt)
		if err != nil || !scheduledAt.After(time.Now()) {
			return fmt.Errorf("%w: invalid date and time", ErrInvalidPayload)
		}
	}
	return nil
}
