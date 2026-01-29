package models

import (
	"github.com/shopspring/decimal"
)

type Plan struct {
	ID          int64           `gorm:"primaryKey;column:id"`
	Title       string          `gorm:"uniqueIndex;column:title"`
	Description string          `gorm:"column:description"`
	PeriodDays  int             `gorm:"column:period_days"`
	Role        int             `gorm:"column:role"`
	Price       decimal.Decimal `gorm:"type:decimal(10,2);column:price"`
}
