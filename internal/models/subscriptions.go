package models

import (
	"time"
)

type Subscription struct {
	ID                   int64     `gorm:"primaryKey;column:id"`
	UserID               int64     `gorm:"column:user_id"`
	PlanID               int64     `gorm:"column:plan_id"`
	EndDate              time.Time `gorm:"column:end_date"`
	SubscribeAt          time.Time `gorm:"column:subscribe_at;autoCreateTime"`
	Active               bool      `gorm:"column:active"`
	UnactivateBySurprise bool      `gorm:"column:unactivate_by_surprise"`
	SurpriseDescription  string    `gorm:"column:surprise_description"`
}
