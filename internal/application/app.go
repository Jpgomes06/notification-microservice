package application

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.mongodb.org/mongo-driver/mongo"

	rabbitmqgateway "notification-microservice/infra/rabbitmq-gateway"
	httpadapter "notification-microservice/internal/adapters/inbound/http"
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
	scheduler   *applicationnotification.Scheduler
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
	provider := notificationprovider.NewProvider(database)
	processor := applicationnotification.NewProcessor(consumerRepository, provider)
	a.resources.consumer = rabbitmqadapter.NewConsumer(processor, deliveries, rabbitMQ)
	a.resources.scheduler = applicationnotification.NewScheduler(consumerRepository, provider)

	optOutChecker := repository.RandomOptOutChecker{}
	notificationRepository := repository.NewNotificationRepository(rabbitMQ)
	notificationService := service.NewNotificationService(optOutChecker, notificationRepository, consumerRepository)
	a.resources.server = &http.Server{Addr: a.config.HTTPAddress, Handler: httpadapter.NewHandler(notificationService)}
	return nil
}

func (a *App) Run(ctx context.Context) error {
	if a.resources.consumer == nil || a.resources.server == nil {
		return fmt.Errorf("application resources are not built")
	}
	consumerErrors := make(chan error, 1)
	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	go func() { consumerErrors <- a.resources.consumer.Start(consumerCtx) }()
	schedulerCtx, cancelScheduler := context.WithCancel(ctx)
	schedulerDone := make(chan struct{})
	go func() {
		defer close(schedulerDone)
		a.resources.scheduler.Run(schedulerCtx)
	}()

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
	cancelScheduler()
	<-schedulerDone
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

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
