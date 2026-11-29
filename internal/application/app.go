package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/mongo"

	"notification-microservice/domain"
	rabbitmqgateway "notification-microservice/infra/rabbitmq-gateway"
	rabbitmqadapter "notification-microservice/internal/adapters/inbound/rabbitmq"
	mongoadapter "notification-microservice/internal/adapters/outbound/mongodb"
	notificationprovider "notification-microservice/internal/adapters/outbound/notification"
	applicationnotification "notification-microservice/internal/application/notification"
	"notification-microservice/repository"
	"notification-microservice/service"
)

const notificationQueue = "notifications"

type Config struct {
	RabbitMQURL string
	MongoURI    string
	MongoDB     string
	HTTPAddress string
}

type resources struct {
	mongoClient *mongo.Client
	rabbitMQ    *rabbitmqgateway.Client
	deliveries  <-chan amqp.Delivery
	consumer    *rabbitmqadapter.Consumer
	server      *http.Server
}

type App struct {
	config    Config
	resources resources
}

func NewApp() *App {
	return &App{}
}

func (a *App) BuildConfiguration() *App {
	a.config = Config{
		RabbitMQURL: envOrDefault("RABBITMQ_URL", "amqp://user:password@localhost:5672/"),
		MongoURI:    envOrDefault("MONGO_URI", "mongodb://localhost:27017"),
		MongoDB:     envOrDefault("MONGO_DATABASE", "notification_db"),
		HTTPAddress: envOrDefault("HTTP_ADDRESS", ":8080"),
	}
	return a
}

func (a *App) BuildResources(ctx context.Context) error {
	if a.config.MongoURI == "" || a.config.MongoDB == "" || a.config.RabbitMQURL == "" {
		return fmt.Errorf("application configuration is not built")
	}

	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	mongoClient, err := mongoadapter.NewClient(connectCtx, a.config.MongoURI)
	if err != nil {
		return err
	}
	a.resources.mongoClient = mongoClient

	rabbitMQ, err := rabbitmqgateway.NewClient(a.config.RabbitMQURL, notificationQueue)
	if err != nil {
		_ = mongoClient.Disconnect(context.Background())
		a.resources.mongoClient = nil
		return err
	}
	a.resources.rabbitMQ = rabbitMQ

	deliveries, err := rabbitMQ.ConsumeNotifications()
	if err != nil {
		_ = a.Close(context.Background())
		return err
	}
	a.resources.deliveries = deliveries

	database := mongoClient.Database(a.config.MongoDB)
	consumerRepository := mongoadapter.NewNotificationRepository(database)
	processor := applicationnotification.NewProcessor(consumerRepository, notificationprovider.NewProvider(database))
	a.resources.consumer = rabbitmqadapter.NewConsumer(processor, deliveries)

	optOutChecker := repository.RandomOptOutChecker{}
	notificationRepository := repository.NewNotificationRepository(rabbitMQ)
	notificationService := service.NewNotificationService(optOutChecker, notificationRepository)
	mux := http.NewServeMux()
	mux.HandleFunc("/ping", pingHandler)
	mux.Handle("/send-notification", errorHandler(sendNotificationHandler(notificationService)))
	a.resources.server = &http.Server{Addr: a.config.HTTPAddress, Handler: mux}
	return nil
}

func (a *App) Run(ctx context.Context) error {
	if a.resources.consumer == nil || a.resources.server == nil {
		return fmt.Errorf("application resources are not built")
	}
	consumerErrors := make(chan error, 1)
	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	go func() { consumerErrors <- a.resources.consumer.Start(consumerCtx) }()

	serverErrors := make(chan error, 1)
	go func() { serverErrors <- a.resources.server.ListenAndServe() }()

	var runErr error
	consumerFinished := false
	select {
	case <-ctx.Done():
	case err := <-consumerErrors:
		consumerFinished = true
		if err != nil {
			runErr = fmt.Errorf("notification consumer stopped: %w", err)
		}
	case err := <-serverErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("http server stopped: %w", err)
		}
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	shutdownErr := a.resources.server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = a.resources.server.Close()
	}
	cancelShutdown()

	cancelConsumer()
	if a.resources.rabbitMQ != nil {
		if err := a.resources.rabbitMQ.CloseConsumer(); err != nil && runErr == nil {
			runErr = fmt.Errorf("close RabbitMQ consumer: %w", err)
		}
	}
	if !consumerFinished {
		consumerErr := <-consumerErrors
		if consumerErr != nil && runErr == nil {
			runErr = fmt.Errorf("notification consumer stopped: %w", consumerErr)
		}
	}
	if shutdownErr != nil && runErr == nil {
		runErr = fmt.Errorf("shutdown http server: %w", shutdownErr)
	}
	return runErr
}

func (a *App) Close(ctx context.Context) error {
	var firstErr error
	if a.resources.server != nil {
		if err := a.resources.server.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if a.resources.rabbitMQ != nil {
		if err := a.resources.rabbitMQ.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if a.resources.mongoClient != nil {
		if err := a.resources.mongoClient.Disconnect(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

type NotificationRequest struct {
	UserID  string `json:"user_id"`
	Message string `json:"message"`
	Type    string `json:"type"`
}

func pingHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

type appHandler func(http.ResponseWriter, *http.Request) error

func errorHandler(fn appHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := fn(w, r); err != nil {
			writeHTTPError(w, err)
		}
	}
}

func sendNotificationHandler(notificationService *service.NotificationService) appHandler {
	return func(w http.ResponseWriter, r *http.Request) error {
		defer r.Body.Close()
		var req NotificationRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			return requestError{message: "Invalid JSON body", status: http.StatusBadRequest}
		}
		notification := domain.Notification{UserID: req.UserID, Message: req.Message, Type: req.Type}
		id, err := domain.NewNotificationID()
		if err != nil {
			return err
		}
		notification.ID = id
		if err := notification.Validate(); err != nil {
			return requestError{message: err.Error(), status: http.StatusBadRequest}
		}
		notification.CreatedAt = time.Now().Format(time.RFC3339)
		if err := notificationService.Send(notification); err != nil {
			return err
		}
		w.Header().Set("Content-Type", "application/json")
		return json.NewEncoder(w).Encode(map[string]string{"message": "success"})
	}
}

type requestError struct {
	message string
	status  int
}

func (e requestError) Error() string { return e.message }

func writeHTTPError(w http.ResponseWriter, err error) {
	var reqErr requestError
	if errors.As(err, &reqErr) {
		http.Error(w, reqErr.message, reqErr.status)
		return
	}
	if errors.Is(err, service.ErrNotificationDiscarded) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"message": "notification discarded: user opted out"})
		return
	}
	if errors.Is(err, service.ErrOptOutCheck) {
		logrus.Errorf("Failed to check opt-out: %v", err)
		http.Error(w, "Failed to check notification preferences", http.StatusBadGateway)
		return
	}
	logrus.Errorf("Failed to send notification: %v", err)
	http.Error(w, "Internal Server Error", http.StatusInternalServerError)
}

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
