package notification

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	"notification-microservice/domain"
)

const SentNotificationCollectionName = "sent_notification"

type Provider struct {
	collection *mongo.Collection
}

func NewProvider(db *mongo.Database) *Provider {
	return &Provider{collection: db.Collection(SentNotificationCollectionName)}
}

func (p *Provider) Send(ctx context.Context, notification domain.Notification) error {
	if p.collection == nil {
		return fmt.Errorf("fake notification collection is not initialized")
	}
	document := bson.M{
		"_id":        notification.ID,
		"user_id":    notification.UserID,
		"message":    notification.Message,
		"type":       notification.Type,
		"created_at": notification.CreatedAt,
		"status":     "sent",
	}
	if _, err := p.collection.InsertOne(ctx, document); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return nil
		}
		return fmt.Errorf("persist fake notification send: %w", err)
	}
	return nil
}
