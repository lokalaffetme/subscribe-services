package service

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"TZ1/internal/models"
	"TZ1/internal/repository"
	"TZ1/pkg/kafka"
)

type EventService struct {
	eventRepo       repository.EventRepository
	subsRepo        repository.SubscriptionRepository
	producers       map[string]*kafka.Producer
	payloadBuilders map[string]func(e *models.Event) ([]byte, error)

	intervalSeconds int
	batchLimit      int
	cleanupDays     int
}

func NewEventService(
	eventRepo repository.EventRepository,
	subsRepo repository.SubscriptionRepository,
	kitchenProducer *kafka.Producer,
	auditProducer *kafka.Producer,
	endingProducer *kafka.Producer,
	endProducer *kafka.Producer,
	intervalSeconds int,
	batchLimit int,
	cleanupDays int,
) *EventService {
	s := &EventService{
		eventRepo:       eventRepo,
		subsRepo:        subsRepo,
		intervalSeconds: intervalSeconds,
		batchLimit:      batchLimit,
		cleanupDays:     cleanupDays,
	}

	s.producers = map[string]*kafka.Producer{
		"kitchen_owner":        kitchenProducer,
		"audit":                auditProducer,
		"ending_kitchen_owner": endingProducer,
		"end_kitchen_owner":    endProducer,
	}

	s.payloadBuilders = map[string]func(e *models.Event) ([]byte, error){
		"kitchen_owner":        s.buildKitchenOwnerPayload,
		"audit":                s.buildGenericPayload,
		"ending_kitchen_owner": s.buildGenericPayload,
		"end_kitchen_owner":    s.buildGenericPayload,
	}

	return s
}

func (s *EventService) RunAll(ctx context.Context) {
	entityTypes := []string{
		"kitchen_owner",
		"audit",
		"ending_kitchen_owner",
		"end_kitchen_owner",
	}

	for _, entityType := range entityTypes {
		go s.runSenderLoop(ctx, entityType)
	}

	go s.runCleanupLoop(ctx)
}

func (s *EventService) runSenderLoop(ctx context.Context, entityType string) {
	producer, ok := s.producers[entityType]
	if !ok {
		return
	}

	buildPayload, ok := s.payloadBuilders[entityType]
	if !ok {
		buildPayload = s.buildGenericPayload
	}

	ticker := time.NewTicker(time.Duration(s.intervalSeconds) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.processBatch(ctx, entityType, producer, buildPayload)
		}
	}
}

func (s *EventService) processBatch(
	ctx context.Context,
	entityType string,
	producer *kafka.Producer,
	buildPayload func(e *models.Event) ([]byte, error),
) {
	events, err := s.eventRepo.GetPendingEvents(ctx, entityType, s.batchLimit)
	if err != nil {
		return
	}

	for _, e := range events {
		s.processEvent(ctx, e, producer, buildPayload)
	}
}

func (s *EventService) processEvent(
	ctx context.Context,
	e *models.Event,
	producer *kafka.Producer,
	buildPayload func(e *models.Event) ([]byte, error),
) {
	payload, err := buildPayload(e)
	if err != nil {
		return
	}

	if err := producer.Send(ctx, nil, payload); err != nil {
		return
	}

	_ = s.eventRepo.UpdateStatus(ctx, e.ID, "sent")
}

func (s *EventService) runCleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(24 * time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = s.eventRepo.DeleteOldEvents(ctx, s.cleanupDays)
		}
	}
}

func (s *EventService) buildKitchenOwnerPayload(e *models.Event) ([]byte, error) {
	var msg models.AuditMessage
	if err := json.Unmarshal(e.Message, &msg); err != nil {
		return nil, fmt.Errorf("unmarshal event message: %w", err)
	}

	userID, _ := msg.Details["user_id"].(float64)
	subID, _ := msg.Details["subscription_id"].(float64)
	endDateStr, _ := msg.Details["end_date"].(string)

	var endDate time.Time
	var err error
	if endDateStr != "" {
		endDate, err = time.Parse(time.RFC3339, endDateStr)
		if err != nil {
			endDate = time.Time{}
		}
	}

	out := models.NewKitchenOwnerSubscriptionMessage{
		UserID:           int64(userID),
		SubscribeID:      int64(subID),
		SubscribeEndDate: endDate,
	}
	return json.Marshal(out)
}

func (s *EventService) buildGenericPayload(e *models.Event) ([]byte, error) {
	return e.Message, nil
}
