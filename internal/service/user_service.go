package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"TZ1/internal/models"
	"TZ1/internal/repository"

	"gorm.io/gorm"
)

type UserService struct {
	userRepo  repository.UserRepository
	subsRepo  repository.SubscriptionRepository
	eventRepo repository.EventRepository
}

func NewUserService(
	userRepo repository.UserRepository,
	subsRepo repository.SubscriptionRepository,
	eventRepo repository.EventRepository,
) *UserService {
	return &UserService{
		userRepo:  userRepo,
		subsRepo:  subsRepo,
		eventRepo: eventRepo,
	}
}

func (s *UserService) HandleNewUser(ctx context.Context, msg models.NewUserMassage) error {
	if msg.Role != 1 {
		return nil
	}

	existing, err := s.userRepo.GetByUserId(ctx, msg.UserID)
	if err != nil {
		return fmt.Errorf("get user by user_id: %w", err)
	}
	if existing != nil {
		return nil
	}

	user := &models.User{
		UserID:      msg.UserID,
		Role:        msg.Role,
		BlockStatus: false,
	}

	if err := s.userRepo.Create(ctx, user); err != nil {
		return fmt.Errorf("create user: %w", err)
	}

	return nil
}

func (s *UserService) HandleBlockUser(ctx context.Context, msg models.BlockUserMessage) error {
	if err := s.userRepo.UpdateBlockStatus(ctx, msg.UserID, true); err != nil {
		return fmt.Errorf("update block status: %w", err)
	}
	return nil
}

func (s *UserService) HandleUnblockUser(ctx context.Context, msg models.UnblockUserMessage) error {
	if err := s.userRepo.UpdateBlockStatus(ctx, msg.UserID, false); err != nil {
		return fmt.Errorf("update block status: %w", err)
	}
	return nil
}

func (s *UserService) HandleDeletedUser(ctx context.Context, msg models.DeletedUserMessage) error {
	_, err := s.userRepo.GetByUserId(ctx, msg.UserID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return fmt.Errorf("get user by user_id: %w", err)
	}

	subs, err := s.subsRepo.GetByUserID(ctx, msg.UserID)
	if err != nil {
		return fmt.Errorf("get subscriptions by user_id: %w", err)
	}

	const desc = "subscription deactivated due to user deletion"

	for _, sub := range subs {
		sub.Active = false
		sub.UnactivateBySurprise = true
		sub.SurpriseDescription = desc

		if err := s.subsRepo.Update(ctx, sub); err != nil {
			return fmt.Errorf("update subscription %d: %w", sub.ID, err)
		}

		audit := models.AuditMessage{
			Timestamp: time.Now(),
			Action:    "subscription_deactivated_by_user_delete",
			Details: map[string]interface{}{
				"user_id":         msg.UserID,
				"subscription_id": sub.ID,
				"description":     desc,
			},
		}

		data, err := json.Marshal(audit)
		if err != nil {
			return fmt.Errorf("marshal audit message: %w", err)
		}

		event := &models.Event{
			EntityType: "audit",
			Status:     "waiting_for_send",
			Message:    data,
		}

		if err := s.eventRepo.Create(ctx, event); err != nil {
			return fmt.Errorf("create audit event: %w", err)
		}
	}

	return nil
}
