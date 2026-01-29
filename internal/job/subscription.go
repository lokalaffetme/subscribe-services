package job

import (
	"TZ1/internal/models"
	"TZ1/internal/repository"
	"TZ1/internal/repository/transactor"
	"context"
	"encoding/json"
	"log"
	"time"
)

type SubscriptionExpirationWorker struct {
	dbProvider transactor.DBProvider
	subsRepo   repository.SubscriptionRepository
	eventRepo  repository.EventRepository
	config     ExpirationConfig
}

type ExpirationConfig struct {
	CheckInterval   time.Duration
	DaysBeforeAlert int
}

func NewSubscriptionExpirationWorker(
	dbProvider transactor.DBProvider,
	subsRepo repository.SubscriptionRepository,
	eventRepo repository.EventRepository,
	config ExpirationConfig,
) *SubscriptionExpirationWorker {
	return &SubscriptionExpirationWorker{
		dbProvider: dbProvider,
		subsRepo:   subsRepo,
		eventRepo:  eventRepo,
		config:     config,
	}
}

func (w *SubscriptionExpirationWorker) Run(ctx context.Context) {
	ticker := time.NewTicker(w.config.CheckInterval)
	defer ticker.Stop()

	w.doCheck(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.doCheck(ctx)
		}
	}
}

func (w *SubscriptionExpirationWorker) doCheck(ctx context.Context) {

	w.handleEndingSoon(ctx, w.config.DaysBeforeAlert)

	w.handleExpired(ctx)
}

func (w *SubscriptionExpirationWorker) handleEndingSoon(ctx context.Context, daysBefore int) {
	subs, err := w.subsRepo.GetExpiringSubscriptions(ctx, daysBefore)
	if err != nil {
		return
	}

	for _, sub := range subs {
		w.createEndingEvent(ctx, *sub, daysBefore)
	}
}

func (w *SubscriptionExpirationWorker) createEndingEvent(ctx context.Context, sub models.Subscription, daysBefore int) {
	msg := models.EndingKitchenOwnerSubscriptionMessage{
		UserID:         sub.UserID,
		SubscriptionID: sub.ID,
		DaysBeforeEnd:  daysBefore,
	}

	data, err := json.Marshal(msg)
	if err != nil {
		return
	}

	event := &models.Event{
		EntityType: "ending_kitchen_owner",
		Status:     "waiting_for_send",
		Message:    data,
		CreateAt:   time.Now(),
	}

	if err := w.eventRepo.Create(ctx, event); err != nil {
		log.Println("failed to create ending event", "err", err.Error())
	}
}

func (w *SubscriptionExpirationWorker) handleExpired(ctx context.Context) {
	subs, err := w.subsRepo.GetExpiredActive(ctx)
	if err != nil {
		return
	}

	for _, sub := range subs {
		if err := w.processExpiredSubscription(ctx, *sub); err != nil {
			log.Println("failed to process expired subscription", "err", err.Error())
		}
	}
}

func (w *SubscriptionExpirationWorker) processExpiredSubscription(ctx context.Context, sub models.Subscription) error {
	return w.dbProvider.Do(ctx, func(ctx context.Context) error {
		if err := w.subsRepo.UpdateActiveStatus(ctx, sub.ID, false); err != nil {
			return err
		}

		if sub.PlanID == 1 {
			if err := w.createEndEvent(ctx, sub); err != nil {
				log.Println("failed to create event", "err", err.Error())
			}
		}

		if err := w.createAuditEvent(ctx, sub); err != nil {
			log.Println("failed to create audit event", "err", err.Error())
		}

		return nil
	})
}

func (w *SubscriptionExpirationWorker) createEndEvent(ctx context.Context, sub models.Subscription) error {
	endMsg := models.EndKitchenOwnerSubscriptionMessage{
		UserID:         sub.UserID,
		SubscriptionID: sub.ID,
	}

	data, err := json.Marshal(endMsg)
	if err != nil {
		return err
	}

	event := &models.Event{
		EntityType: "end_kitchen_owner",
		Status:     "waiting_for_send",
		Message:    data,
		CreateAt:   time.Now(),
	}

	return w.eventRepo.Create(ctx, event)
}

func (w *SubscriptionExpirationWorker) createAuditEvent(ctx context.Context, sub models.Subscription) error {
	audit := models.AuditMessage{
		Timestamp: time.Now(),
		Action:    "subscription_expired",
		Details: map[string]interface{}{
			"user_id":         sub.UserID,
			"subscription_id": sub.ID,
			"end_date":        sub.EndDate.Format(time.DateTime),
			"plan_id":         sub.PlanID,
		},
	}

	data, err := json.Marshal(audit)
	if err != nil {
		return err
	}

	event := &models.Event{
		EntityType: "audit",
		Status:     "waiting_for_send",
		Message:    data,
		CreateAt:   time.Now(),
	}

	return w.eventRepo.Create(ctx, event)
}
