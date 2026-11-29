package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/inbound"
)

var ErrDeliveriesClosed = errors.New("rabbitmq deliveries channel closed unexpectedly")

type Consumer struct {
	processor  inbound.NotificationProcessor
	deliveries <-chan amqp.Delivery
}

func NewConsumer(processor inbound.NotificationProcessor, deliveries <-chan amqp.Delivery) *Consumer {
	return &Consumer{processor: processor, deliveries: deliveries}
}

func (c *Consumer) ProcessMessage(ctx context.Context, msg amqp.Delivery) error {
	var notification domain.Notification
	if err := json.Unmarshal(msg.Body, &notification); err != nil {
		return fmt.Errorf("%w: decode notification payload: %v", domain.ErrInvalidPayload, err)
	}
	if err := notification.Validate(); err != nil {
		return err
	}

	if notification.CreatedAt == "" {
		notification.CreatedAt = time.Now().Format(time.RFC3339)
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
			c.handleDelivery(ctx, msg)
		}
	}
}

func (c *Consumer) handleDelivery(ctx context.Context, msg amqp.Delivery) {
	if ctx.Err() != nil {
		logrus.Info("Notification consumer stopped due to context cancellation")
		return
	}

	if err := c.ProcessMessage(ctx, msg); err != nil {
		logrus.Errorf("Error processing notification message: %v", err)
		requeue := !errors.Is(err, domain.ErrInvalidPayload)
		logDeliveryError("reject", msg.Nack(false, requeue))
		return
	}

	logDeliveryError("acknowledge", msg.Ack(false))
}

func logDeliveryError(action string, err error) {
	if err != nil {
		logrus.Errorf("Failed to %s RabbitMQ message: %v", action, err)
	}
}
