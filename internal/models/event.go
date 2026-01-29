package models

import (
	"time"

	"gorm.io/datatypes"
)

type Event struct {
	ID         int64          `gorm:"primaryKey;column:id"`
	CreateAt   time.Time      `gorm:"column:create_at;autoCreateTime"`
	EntityType string         `gorm:"column:entity_type"`
	Status     string         `gorm:"column:status;default:waiting_for_send"`
	Message    datatypes.JSON `gorm:"column:message;type:jsonb"`
}

func (Event) TableName() string {
	return "to_send_events"
}
