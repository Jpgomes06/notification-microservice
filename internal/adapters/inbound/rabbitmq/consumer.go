package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/inbound"
)

var ErrDeliveriesClosed = errors.New("rabbitmq deliveries channel closed unexpectedly")

type Consumer struct {
	processor      inbound.NotificationProcessor
	deliveries     <-chan amqp.Delivery
	retryScheduler RetryScheduler
}

type RetryScheduler interface {
	ScheduleRetry(message []byte) error
}

func NewConsumer(processor inbound.NotificationProcessor, deliveries <-chan amqp.Delivery, retryScheduler RetryScheduler) *Consumer {
	return &Consumer{processor: processor, deliveries: deliveries, retryScheduler: retryScheduler}
}

func (c *Consumer) ProcessMessage(ctx context.Context, msg amqp.Delivery) error {
	var notification domain.Notification
	if err := json.Unmarshal(msg.Body, &notification); err != nil {
		return fmt.Errorf("%w: decode notification payload: %v", domain.ErrInvalidPayload, err)
	}
	if err := notification.Validate(); err != nil {
		return err
	}

	return c.processor.Process(ctx, notification)
}

func (c *Consumer) Start(ctx context.Context) error {
	logrus.Info("Starting notification consumer, listening for messages...")
	for {
		select {
		case <-ctx.Done():
			logrus.Info("Notification consumer stopped due to context cancellation")
			return nil
		case msg, ok := <-c.deliveries:
			if !ok {
				if ctx.Err() != nil {
					logrus.Info("Notification consumer stopped due to context cancellation")
					return nil
				}
				return ErrDeliveriesClosed
			}
			if err := c.handleDelivery(ctx, msg); err != nil {
				return err
			}
		}
	}
}

func (c *Consumer) handleDelivery(ctx context.Context, msg amqp.Delivery) error {
	if ctx.Err() != nil {
		logrus.Info("Notification consumer stopped due to context cancellation")
		return nil
	}

	if err := c.ProcessMessage(ctx, msg); err != nil {
		logrus.Errorf("Error processing notification message: %v", err)
		if errors.Is(err, domain.ErrInvalidPayload) {
			logDeliveryError("reject", msg.Nack(false, false))
			return nil
		}
		if !errors.Is(err, inbound.ErrRetryable) {
			return fmt.Errorf("notification processor returned an unclassified error: %w", err)
		}
		if c.retryScheduler == nil {
			return fmt.Errorf("schedule notification retry: retry scheduler is not configured")
		}
		if err := c.retryScheduler.ScheduleRetry(msg.Body); err != nil {
			return fmt.Errorf("schedule notification retry: %w", err)
		}
		if err := msg.Ack(false); err != nil {
			return fmt.Errorf("acknowledge notification after scheduling retry: %w", err)
		}
		return nil
	}

	if err := msg.Ack(false); err != nil {
		return fmt.Errorf("acknowledge notification: %w", err)
	}
	return nil
}

func logDeliveryError(action string, err error) {
	if err != nil {
		logrus.Errorf("Failed to %s RabbitMQ message: %v", action, err)
	}
}
