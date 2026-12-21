package httpadapter

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/sirupsen/logrus"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/inbound"
)

type NotificationRequest struct {
	UserID      string `json:"user_id"`
	Message     string `json:"message"`
	Type        string `json:"type"`
	ScheduledAt string `json:"scheduled_at,omitempty"`
}

type appHandler func(http.ResponseWriter, *http.Request) error

type requestError struct {
	message string
	status  int
}

func (e requestError) Error() string { return e.message }

func NewHandler(sender inbound.NotificationSender) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ping", pingHandler)
	mux.Handle("/send-notification", errorHandler(sendNotificationHandler(sender)))
	return mux
}

func pingHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
}

func errorHandler(fn appHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := fn(w, r); err != nil {
			writeHTTPError(w, err)
		}
	}
}

func sendNotificationHandler(sender inbound.NotificationSender) appHandler {
	return func(w http.ResponseWriter, r *http.Request) error {
		if r.Method != http.MethodPost {
			return requestError{message: "Method not allowed", status: http.StatusMethodNotAllowed}
		}
		defer r.Body.Close()
		var req NotificationRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			return requestError{message: "Invalid JSON body", status: http.StatusBadRequest}
		}
		notification := domain.Notification{
			UserID: req.UserID, Message: req.Message, Type: req.Type, ScheduledAt: req.ScheduledAt,
		}
		if err := sender.Send(r.Context(), notification); err != nil {
			return err
		}
		w.Header().Set("Content-Type", "application/json")
		return json.NewEncoder(w).Encode(map[string]string{"message": "success"})
	}
}

func writeHTTPError(w http.ResponseWriter, err error) {
	var reqErr requestError
	if errors.As(err, &reqErr) {
		http.Error(w, reqErr.message, reqErr.status)
		return
	}
	if errors.Is(err, domain.ErrInvalidPayload) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if errors.Is(err, inbound.ErrNotificationDiscarded) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"message": "notification discarded: user opted out"})
		return
	}
	if errors.Is(err, inbound.ErrOptOutCheck) {
		logrus.Errorf("Failed to check opt-out: %v", err)
		http.Error(w, "Failed to check notification preferences", http.StatusBadGateway)
		return
	}
	logrus.Errorf("Failed to send notification: %v", err)
	http.Error(w, "Internal Server Error", http.StatusInternalServerError)
}
