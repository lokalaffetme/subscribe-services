package repository

import (
	"TZ1/internal/repository/transactor"
	"context"
	"errors"
	"time"

	"TZ1/internal/models"
)

type eventRepository struct {
	db transactor.DBProvider
}

func NewEventRepository(db transactor.DBProvider) EventRepository {
	return &eventRepository{db: db}
}

func (r *eventRepository) Create(ctx context.Context, event *models.Event) error {
	return r.db.Conn(ctx).WithContext(ctx).Create(event).Error
}

func (r *eventRepository) GetPendingEvents(ctx context.Context, entityType string, limit int) ([]*models.Event, error) {
	conn := r.db.Conn(ctx)
	var events []*models.Event
	err := conn.WithContext(ctx).
		Where("entity_type = ? AND status = ?", entityType, "waiting_for_send").
		Order("create_at ASC").
		Limit(limit).
		Find(&events).Error
	if err != nil {
		return nil, err
	}
	return events, nil
}

func (r *eventRepository) Update(ctx context.Context, event *models.Event) error {
	conn := r.db.Conn(ctx)
	result := conn.WithContext(ctx).
		Model(&models.Event{}).
		Where("id = ?", event.ID).
		Updates(event)

	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return errors.New("no event with this id")
	}

	return nil
}

func (r *eventRepository) UpdateStatus(ctx context.Context, eventID int64, status string) error {
	conn := r.db.Conn(ctx)
	result := conn.WithContext(ctx).
		Model(&models.Event{}).
		Where("id = ?", eventID).
		Update("status", status)

	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return errors.New("no event with this id")
	}
	return nil
}

func (r *eventRepository) DeleteOldEvents(ctx context.Context, retentionDays int) error {
	conn := r.db.Conn(ctx)
	timeDeleter := time.Now().AddDate(0, 0, -retentionDays)
	deleter := conn.WithContext(ctx).
		Where("create_at < ?", timeDeleter).
		Delete(&models.Event{})

	if deleter.Error != nil {
		return deleter.Error
	}
	return nil
}
