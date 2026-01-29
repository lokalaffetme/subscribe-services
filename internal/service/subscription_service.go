package service

import (
	"TZ1/internal/repository/transactor"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"TZ1/internal/clients"
	"TZ1/internal/models"
	"TZ1/internal/repository"
)

type SubscriptionCreator struct {
	dbProvider transactor.DBProvider
	userRepo   repository.UserRepository
	planRepo   repository.PlanRepository
	subsRepo   repository.SubscriptionRepository
	eventRepo  repository.EventRepository
	userClient clients.UserClient
	billClient clients.BillingClient
}

func NewSubscriptionCreator(
	userRepo repository.UserRepository,
	planRepo repository.PlanRepository,
	subsRepo repository.SubscriptionRepository,
	eventRepo repository.EventRepository,
	userClient clients.UserClient,
	billClient clients.BillingClient,
) *SubscriptionCreator {
	return &SubscriptionCreator{
		userRepo:   userRepo,
		planRepo:   planRepo,
		subsRepo:   subsRepo,
		eventRepo:  eventRepo,
		userClient: userClient,
		billClient: billClient,
	}
}

func (s *SubscriptionCreator) Execute(ctx context.Context, userID, planID int64) (*models.Subscription, error) {
	user, err := s.userRepo.GetByUserId(ctx, userID)
	if err != nil {
		if errors.Is(err, repository.ErrUserNotFound) {
			externalUser, err := s.userClient.GetUserById(ctx, userID)
			if err != nil {

				return nil, fmt.Errorf("user not found in external UsersService: %w", err)
			}
			user = &models.User{
				UserID:      externalUser.UserId,
				Role:        externalUser.Role,
				BlockStatus: externalUser.BlockStatus,
			}

			if err := s.userRepo.Create(ctx, user); err != nil {
				return nil, fmt.Errorf("create local user: %w", err)
			}
		}
		return nil, fmt.Errorf("error request: %w", err)
	}

	plan, err := s.planRepo.GetByID(ctx, planID)
	if err != nil {
		if errors.Is(err, repository.ErrPlanNotFound) {
			return nil, fmt.Errorf("plan not found")
		}
		return nil, fmt.Errorf("get plan: %w", err)
	}

	if plan.Role != user.Role {
		return nil, fmt.Errorf("plan role %d does not match user role %d", plan.Role, user.Role)
	}

	activeSubs, err := s.subsRepo.GetActiveByUserAndPlan(ctx, userID, planID)
	if activeSubs != nil {
		return nil, fmt.Errorf("active subscription for this plan already exists")
	}
	if err != nil && !errors.Is(err, repository.ErrSubscribeNotFound) {
		return nil, fmt.Errorf("check active subscriptions: %w", err)
	}

	count, err := s.subsRepo.CountByUser(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("count user subscriptions: %w", err)
	}
	idempotencyKey := fmt.Sprintf("%d:%d:%d", userID, planID, count)

	amountFloat, _ := plan.Price.Float64()
	if err := s.billClient.WithdrawForSubscription(ctx, userID, amountFloat, planID, idempotencyKey); err != nil {
		return nil, fmt.Errorf("billing withdraw failed: %w", err)
	}

	endDate := time.Now().AddDate(0, 0, plan.PeriodDays)
	sub := &models.Subscription{
		UserID:  userID,
		PlanID:  planID,
		EndDate: endDate,
		Active:  true,
	}

	err = s.dbProvider.Do(ctx, func(ctx context.Context) error {
		if err := s.subsRepo.Create(ctx, sub); err != nil {
			return fmt.Errorf("create subscription: %w", err)
		}

		if planID == 1 {
			if err := s.createEvent(ctx, "kitchen_owner", userID, sub.ID, endDate); err != nil {
				return err
			}
		}
		if err := s.createEvent(ctx, "audit", userID, sub.ID, endDate); err != nil {
			return err
		}

		return nil
	})

	if err != nil {
		return nil, fmt.Errorf("create subscription: %w", err)
	}

	return sub, nil
}

func (s *SubscriptionCreator) createEvent(ctx context.Context, entityType string, userID, subscriptionID int64, endDate time.Time) error {
	msg := models.AuditMessage{
		Timestamp: time.Now(),
		Action:    "subscription_created",
		Details: map[string]interface{}{
			"user_id":         userID,
			"subscription_id": subscriptionID,
			"entity_type":     entityType,
			"end_date":        endDate.Format(time.DateTime),
		},
	}

	jsonData, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal event message: %w", err)
	}

	event := &models.Event{
		EntityType: entityType,
		Status:     "waiting_for_send",
		Message:    jsonData,
	}

	if err := s.eventRepo.Create(ctx, event); err != nil {
		return fmt.Errorf("create event: %w", err)
	}

	return nil
}
