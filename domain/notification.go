package domain

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
)

var ErrInvalidPayload = errors.New("invalid notification payload")

var supportedNotificationTypes = map[string]struct{}{
	"web":   {},
	"push":  {},
	"sms":   {},
	"email": {},
}

type Notification struct {
	ID        string `json:"notification_id"`
	UserID    string `json:"user_id"`
	Message   string `json:"message"`
	Type      string `json:"type"`
	CreatedAt string `json:"created_at"`
}

func NewNotificationID() (string, error) {
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return "", fmt.Errorf("generate notification id: %w", err)
	}
	return hex.EncodeToString(id), nil
}

func (n Notification) Validate() error {
	if n.ID == "" {
		return fmt.Errorf("%w: notification_id is required", ErrInvalidPayload)
	}
	if n.UserID == "" || n.Message == "" || n.Type == "" {
		return fmt.Errorf("%w: user_id, message, and type are required", ErrInvalidPayload)
	}
	if _, ok := supportedNotificationTypes[n.Type]; !ok {
		return fmt.Errorf("%w: unsupported notification type %s", ErrInvalidPayload, n.Type)
	}
	return nil
}
