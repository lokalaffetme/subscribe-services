package repository

import (
	"context"

	"TZ1/internal/models"
)

type UserRepository interface {
	Create(ctx context.Context, user *models.User) error
	GetByUserId(ctx context.Context, userID int64) (*models.User, error)
	UpdateBlockStatus(ctx context.Context, user int64, blockStatus bool) error
}

type PlanRepository interface {
	Create(ctx context.Context, plan *models.Plan) error
	GetByID(ctx context.Context, id int64) (*models.Plan, error)
	GetAll(ctx context.Context) ([]*models.Plan, error)
	Update(ctx context.Context, plan *models.Plan) error
	Delete(ctx context.Context, id int64) error
}

type SubscriptionRepository interface {
	Create(ctx context.Context, subscription *models.Subscription) error
	GetByUserID(ctx context.Context, userID int64) ([]*models.Subscription, error)
	GetActiveByUserAndPlan(ctx context.Context, userID, planID int64) (*models.Subscription, error)
	GetExpiringSubscriptions(ctx context.Context, daysBefore int) ([]*models.Subscription, error)
	GetExpiredActive(ctx context.Context) ([]*models.Subscription, error)
	Update(ctx context.Context, subscription *models.Subscription) error
	UpdateActiveStatus(ctx context.Context, subscriptionID int64, active bool) error
	CountByUser(ctx context.Context, userID int64) (int, error)
}

type EventRepository interface {
	Create(ctx context.Context, event *models.Event) error
	GetPendingEvents(ctx context.Context, entityType string, limit int) ([]*models.Event, error)
	Update(ctx context.Context, event *models.Event) error
	UpdateStatus(ctx context.Context, eventID int64, status string) error
	DeleteOldEvents(ctx context.Context, retentionDays int) error
}
