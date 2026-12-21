package mongodb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"notification-microservice/domain"
	"notification-microservice/internal/ports/outbound"
)

const NotificationCollectionName = "notification"

type notificationDocument struct {
	ID          string     `bson:"_id"`
	UserID      string     `bson:"user_id"`
	Message     string     `bson:"message"`
	Type        string     `bson:"type"`
	CreatedAt   string     `bson:"created_at"`
	ScheduledAt *time.Time `bson:"scheduled_at,omitempty"`
	Status      string     `bson:"status"`
	ClaimID     string     `bson:"claim_id,omitempty"`
}

const notificationStatusSent = "sent"
const notificationStatusPending = "pending"
const notificationStatusSending = "sending"

const notificationClaimTimeout = 30 * time.Second

func toNotificationDocument(notification domain.Notification) (notificationDocument, error) {
	document := notificationDocument{
		ID:        notification.ID,
		UserID:    notification.UserID,
		Message:   notification.Message,
		Type:      notification.Type,
		CreatedAt: notification.CreatedAt,
		Status:    notificationStatusPending,
	}
	if notification.ScheduledAt != "" {
		scheduledAt, err := time.Parse(time.RFC3339, notification.ScheduledAt)
		if err != nil {
			return notificationDocument{}, fmt.Errorf("parse scheduled notification time: %w", err)
		}
		document.ScheduledAt = &scheduledAt
	}
	return document, nil
}

func fromNotificationDocument(document notificationDocument) domain.Notification {
	notification := domain.Notification{
		ID: document.ID, UserID: document.UserID, Message: document.Message,
		Type: document.Type, CreatedAt: document.CreatedAt,
	}
	if document.ScheduledAt != nil {
		notification.ScheduledAt = document.ScheduledAt.Format(time.RFC3339)
	}
	return notification
}

type NotificationRepository struct {
	collection *mongo.Collection
}

func NewNotificationRepository(db *mongo.Database) *NotificationRepository {
	return &NotificationRepository{collection: db.Collection(NotificationCollectionName)}
}

func (r *NotificationRepository) Schedule(ctx context.Context, notification domain.Notification) error {
	if r.collection == nil {
		return fmt.Errorf("mongo collection is not initialized")
	}
	document, err := toNotificationDocument(notification)
	if err != nil {
		return err
	}
	if _, err := r.collection.UpdateOne(ctx, bson.M{"_id": notification.ID}, bson.M{"$setOnInsert": document}, options.Update().SetUpsert(true)); err != nil {
		return fmt.Errorf("store scheduled notification in mongodb: %w", err)
	}
	return nil
}

func (r *NotificationRepository) Claim(ctx context.Context, notification domain.Notification) (outbound.NotificationClaim, error) {
	if r.collection == nil {
		return outbound.NotificationClaim{}, fmt.Errorf("mongo collection is not initialized")
	}
	claimToken, err := domain.NewNotificationID()
	if err != nil {
		return outbound.NotificationClaim{}, fmt.Errorf("generate notification claim token: %w", err)
	}

	document, err := toNotificationDocument(notification)
	if err != nil {
		return outbound.NotificationClaim{}, err
	}
	filter := bson.M{"_id": notification.ID}
	if _, err := r.collection.UpdateOne(ctx, filter, bson.M{"$setOnInsert": document}, options.Update().SetUpsert(true)); err != nil {
		return outbound.NotificationClaim{}, fmt.Errorf("upsert notification into mongodb: %w", err)
	}

	claimFilter := bson.M{
		"_id": notification.ID,
		"$or": []bson.M{
			{"status": bson.M{"$in": []string{notificationStatusPending, ""}}},
			{"status": notificationStatusSending, "claimed_at": bson.M{"$lt": time.Now().Add(-notificationClaimTimeout)}},
		},
	}
	result := r.collection.FindOneAndUpdate(ctx, claimFilter,
		bson.M{"$set": bson.M{"status": notificationStatusSending, "claimed_at": time.Now(), "claim_id": claimToken}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	)
	var claimed notificationDocument
	if err := result.Decode(&claimed); err != nil {
		if err == mongo.ErrNoDocuments {
			var existing notificationDocument
			if err := r.collection.FindOne(ctx, filter).Decode(&existing); err != nil {
				return outbound.NotificationClaim{}, fmt.Errorf("read notification status from mongodb: %w", err)
			}
			if existing.Status == notificationStatusSent {
				return outbound.NotificationClaim{Status: outbound.NotificationAlreadySent}, nil
			}
			return outbound.NotificationClaim{Status: outbound.NotificationClaimActive}, nil
		}
		return outbound.NotificationClaim{}, fmt.Errorf("claim notification in mongodb: %w", err)
	}
	return outbound.NotificationClaim{Status: outbound.NotificationClaimed, Token: claimed.ClaimID}, nil
}

func (r *NotificationRepository) ClaimDue(ctx context.Context, now time.Time) (*outbound.NotificationClaim, error) {
	if r.collection == nil {
		return nil, fmt.Errorf("mongo collection is not initialized")
	}
	claimToken, err := domain.NewNotificationID()
	if err != nil {
		return nil, fmt.Errorf("generate notification claim token: %w", err)
	}
	claimFilter := bson.M{
		"scheduled_at": bson.M{"$lte": now},
		"$or": []bson.M{
			{"status": notificationStatusPending},
			{"status": notificationStatusSending, "claimed_at": bson.M{"$lt": now.Add(-notificationClaimTimeout)}},
		},
	}
	result := r.collection.FindOneAndUpdate(ctx, claimFilter,
		bson.M{"$set": bson.M{"status": notificationStatusSending, "claimed_at": now, "claim_id": claimToken}},
		options.FindOneAndUpdate().SetReturnDocument(options.After).SetSort(bson.D{{Key: "scheduled_at", Value: 1}}),
	)
	var claimed notificationDocument
	if err := result.Decode(&claimed); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, fmt.Errorf("claim due notification in mongodb: %w", err)
	}
	return &outbound.NotificationClaim{
		Status: outbound.NotificationClaimed, Token: claimed.ClaimID,
		Notification: fromNotificationDocument(claimed),
	}, nil
}

func (r *NotificationRepository) Release(ctx context.Context, notificationID, claimToken string) error {
	if r.collection == nil {
		return fmt.Errorf("mongo collection is not initialized")
	}
	result, err := r.collection.UpdateOne(ctx,
		bson.M{"_id": notificationID, "status": notificationStatusSending, "claim_id": claimToken},
		bson.M{"$set": bson.M{"status": notificationStatusPending}, "$unset": bson.M{"claimed_at": "", "claim_id": ""}},
	)
	if err != nil {
		return fmt.Errorf("release notification claim in mongodb: %w", err)
	}
	if result.MatchedCount == 0 {
		return fmt.Errorf("notification %s is not claimed in mongodb", notificationID)
	}
	return nil
}

func (r *NotificationRepository) MarkSent(ctx context.Context, notificationID, claimToken string) error {
	if r.collection == nil {
		return fmt.Errorf("mongo collection is not initialized")
	}
	result, err := r.collection.UpdateOne(ctx,
		bson.M{"_id": notificationID, "status": notificationStatusSending, "claim_id": claimToken},
		bson.M{"$set": bson.M{"status": notificationStatusSent}, "$unset": bson.M{"claimed_at": "", "claim_id": ""}},
	)
	if err != nil {
		return fmt.Errorf("mark notification as sent in mongodb: %w", err)
	}
	if result.MatchedCount == 0 {
		return fmt.Errorf("notification %s not found in mongodb", notificationID)
	}
	return nil
}
