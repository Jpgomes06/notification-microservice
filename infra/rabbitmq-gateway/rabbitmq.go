package rabbitmqgateway

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Client struct {
	connection *amqp.Connection
	publish    *amqp.Channel
	consumer   *amqp.Channel
	queue      string
}

func NewClient(url, queue string) (*Client, error) {
	connection, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("connect to rabbitmq: %w", err)
	}
	publish, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("open rabbitmq publish channel: %w", err)
	}
	if _, err := publish.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		_ = publish.Close()
		_ = connection.Close()
		return nil, fmt.Errorf("declare rabbitmq queue: %w", err)
	}
	return &Client{connection: connection, publish: publish, queue: queue}, nil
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

func (c *Client) PublishNotification(message []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.publish.PublishWithContext(ctx, "", c.queue, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        message,
	}); err != nil {
		return fmt.Errorf("publish rabbitmq message: %w", err)
	}
	return nil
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
	if c.publish != nil {
		if err := c.publish.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if c.connection != nil {
		if err := c.connection.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
