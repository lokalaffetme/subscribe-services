package repository

import (
	"TZ1/internal/repository/transactor"
	"context"
	"errors"
	"time"

	"TZ1/internal/models"

	"gorm.io/gorm"
)

type subscriptionRepo struct {
	db transactor.DBProvider
}

func NewSubscriptionRepo(db transactor.DBProvider) SubscriptionRepository {
	return &subscriptionRepo{db: db}
}

var (
	ErrSubscribeNotFound = errors.New("subscribe not found")
)

func (r *subscriptionRepo) Create(ctx context.Context, data *models.Subscription) error {
	return r.db.Conn(ctx).WithContext(ctx).Create(data).Error
}

func (r *subscriptionRepo) GetByUserID(ctx context.Context, userID int64) ([]*models.Subscription, error) {
	conn := r.db.Conn(ctx)
	var subscriptions []*models.Subscription
	err := conn.WithContext(ctx).Where("user_id = ?", userID).Find(&subscriptions).Error
	if err != nil {
		return nil, err
	}
	return subscriptions, nil
}

func (r *subscriptionRepo) GetActiveByUserAndPlan(ctx context.Context, userID, planID int64) (*models.Subscription, error) {
	conn := r.db.Conn(ctx)
	var subscription models.Subscription
	err := conn.WithContext(ctx).
		Where("user_id = ? AND plan_id = ? AND active = ?", userID, planID, true).
		Take(&subscription).Error

	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrSubscribeNotFound
		}
		return nil, err
	}
	return &subscription, nil
}

func (r *subscriptionRepo) GetExpiringSubscriptions(ctx context.Context, daysBefore int) ([]*models.Subscription, error) {
	conn := r.db.Conn(ctx)
	var subscriptions []*models.Subscription
	targetDate := time.Now().AddDate(0, 0, daysBefore)

	err := conn.WithContext(ctx).Where("active = ? AND end_date BETWEEN ? AND ?", true, time.Now(), targetDate).
		Find(&subscriptions).Error
	if err != nil {
		return nil, err
	}
	return subscriptions, nil
}

func (r *subscriptionRepo) GetExpiredActive(ctx context.Context) ([]*models.Subscription, error) {
	conn := r.db.Conn(ctx)
	var subscriptions []*models.Subscription
	err := conn.WithContext(ctx).Where("active = ? AND end_date <= ?", true, time.Now()).
		Find(&subscriptions).Error
	if err != nil {
		return nil, err
	}
	return subscriptions, nil
}

func (r *subscriptionRepo) Update(ctx context.Context, subscription *models.Subscription) error {
	conn := r.db.Conn(ctx)
	result := conn.WithContext(ctx).
		Model(&models.Subscription{}).
		Where("id = ?", subscription.ID).
		Updates(subscription)

	if result.Error != nil {
		return result.Error
	}

	if result.RowsAffected == 0 {
		return ErrSubscribeNotFound
	}

	return nil
}

func (r *subscriptionRepo) UpdateActiveStatus(ctx context.Context, subscriptionID int64, active bool) error {
	conn := r.db.Conn(ctx)
	result := conn.WithContext(ctx).
		Model(&models.Subscription{}).
		Where("id = ?", subscriptionID).
		Update("active", active)

	if result.Error != nil {
		return result.Error
	}

	if result.RowsAffected == 0 {
		return ErrSubscribeNotFound
	}

	return nil
}

func (r *subscriptionRepo) CountByUser(ctx context.Context, userID int64) (int, error) {
	conn := r.db.Conn(ctx)
	var count int64
	err := conn.WithContext(ctx).Model(&models.Subscription{}).
		Where("user_id = ?", userID).
		Count(&count).Error
	if err != nil {
		return 0, err
	}
	return int(count), nil
}
