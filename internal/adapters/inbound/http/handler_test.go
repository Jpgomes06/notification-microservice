package httpadapter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"notification-microservice/domain"
	"notification-microservice/service"
)

type testOptOutChecker struct{}

func (testOptOutChecker) IsOptedOut(context.Context, string) (bool, error) { return false, nil }

type testNotificationPublisher struct {
	called       bool
	notification domain.Notification
	ctx          context.Context
}

func (p *testNotificationPublisher) Publish(ctx context.Context, notification domain.Notification) error {
	p.called = true
	p.notification = notification
	p.ctx = ctx
	return nil
}

func TestSendNotificationEndpointPublishesValidRequest(t *testing.T) {
	publisher := &testNotificationPublisher{}
	notificationService := service.NewNotificationService(testOptOutChecker{}, publisher)
	handler := NewHandler(notificationService)
	type contextKey struct{}
	ctx := context.WithValue(context.Background(), contextKey{}, "request-context")
	request := httptest.NewRequest(http.MethodPost, "/send-notification", strings.NewReader(
		`{"user_id":"user-123","message":"Hello","type":"email"}`,
	)).WithContext(ctx)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("Expected status %d, got %d: %s", http.StatusOK, response.Code, response.Body.String())
	}
	if !publisher.called {
		t.Fatal("Expected valid request to reach the notification publisher")
	}
	notification := publisher.notification
	if notification.ID == "" {
		t.Fatal("Expected notification ID to be generated before publishing")
	}
	if _, err := time.Parse(time.RFC3339, notification.CreatedAt); err != nil {
		t.Fatalf("Expected a valid created_at before publishing, got %q: %v", notification.CreatedAt, err)
	}
	if notification.UserID != "user-123" || notification.Message != "Hello" || notification.Type != "email" {
		t.Errorf("Published notification does not match request: %+v", notification)
	}
	if publisher.ctx != ctx {
		t.Fatal("Expected request context to reach the publisher")
	}
	if publisher.ctx.Value(contextKey{}) != "request-context" {
		t.Fatal("Expected request context values to reach the publisher")
	}
}
