package rabbitmqgateway

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"notification-microservice/domain"
)

type Client struct {
	connection *amqp.Connection
	consumer   *amqp.Channel
	queue      string
}

const notificationRetryDelay = 30 * time.Second

func NewClient(url, queue string) (*Client, error) {
	connection, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("connect to rabbitmq: %w", err)
	}
	setupChannel, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("open rabbitmq publish channel: %w", err)
	}
	if _, err := setupChannel.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		_ = setupChannel.Close()
		_ = connection.Close()
		return nil, fmt.Errorf("declare rabbitmq queue: %w", err)
	}
	retryQueue := queue + ".retry"
	if _, err := setupChannel.QueueDeclare(retryQueue, true, false, false, false, amqp.Table{
		"x-message-ttl":             int32(notificationRetryDelay.Milliseconds()),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": queue,
	}); err != nil {
		_ = setupChannel.Close()
		_ = connection.Close()
		return nil, fmt.Errorf("declare rabbitmq retry queue: %w", err)
	}
	if err := setupChannel.Close(); err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("close rabbitmq setup channel: %w", err)
	}
	return &Client{connection: connection, queue: queue}, nil
}

func (c *Client) ConsumeNotifications() (<-chan amqp.Delivery, error) {
	channel, err := c.connection.Channel()
	if err != nil {
		return nil, fmt.Errorf("open rabbitmq consumer channel: %w", err)
	}
	if err := channel.Qos(10, 0, false); err != nil {
		_ = channel.Close()
		return nil, fmt.Errorf("set rabbitmq consumer qos: %w", err)
	}
	deliveries, err := channel.Consume(c.queue, "", false, false, false, false, nil)
	if err != nil {
		_ = channel.Close()
		return nil, fmt.Errorf("register rabbitmq consumer: %w", err)
	}
	c.consumer = channel
	return deliveries, nil
}

func (c *Client) PublishNotification(ctx context.Context, notification domain.Notification) error {
	message, err := json.Marshal(notification)
	if err != nil {
		return fmt.Errorf("encode notification: %w", err)
	}
	return c.publishToQueue(ctx, c.queue, message)
}

func (c *Client) ScheduleRetry(message []byte) error {
	return c.publishToQueue(context.Background(), c.queue+".retry", message)
}

func (c *Client) publishToQueue(parent context.Context, queue string, message []byte) error {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	channel, err := c.connection.Channel()
	if err != nil {
		return fmt.Errorf("open rabbitmq publisher channel: %w", err)
	}
	defer channel.Close()
	if err := channel.Confirm(false); err != nil {
		return fmt.Errorf("enable rabbitmq publisher confirms: %w", err)
	}
	confirmations := channel.NotifyPublish(make(chan amqp.Confirmation, 1))
	if err := channel.PublishWithContext(ctx, "", queue, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         message,
	}); err != nil {
		return fmt.Errorf("publish rabbitmq message to %s: %w", queue, err)
	}
	select {
	case confirmation, ok := <-confirmations:
		if !ok {
			return fmt.Errorf("publisher confirm channel closed before confirming message to %s", queue)
		}
		if !confirmation.Ack {
			return fmt.Errorf("rabbitmq negatively acknowledged message to %s", queue)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for rabbitmq publisher confirm for %s: %w", queue, ctx.Err())
	}
}

func (c *Client) CloseConsumer() error {
	if c.consumer == nil {
		return nil
	}
	err := c.consumer.Close()
	c.consumer = nil
	return err
}

func (c *Client) Close() error {
	var firstErr error
	if err := c.CloseConsumer(); err != nil && firstErr == nil {
		firstErr = err
	}
	if c.connection != nil {
		if err := c.connection.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
