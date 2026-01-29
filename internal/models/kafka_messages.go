package models

import "time"

type NewUserMassage struct {
	UserID int64 `json:"user_id"`
	Role   int   `json:"role"`
}

type BlockUserMessage struct {
	UserID      int64     `json:"user_id"`
	BlockTypeID int       `json:"block_type_id"`
	ForeverFlag bool      `json:"forever_flag"`
	BlockAt     time.Time `json:"block_at"`
}

type UnblockUserMessage struct {
	UserID    int64     `json:"user_id"`
	UnblockAt time.Time `json:"unblock_at"`
}

type DeletedUserMessage struct {
	UserID int64 `json:"user_id"`
}

type EndKitchenOwnerSubscriptionMessage struct {
	UserID         int64 `json:"user_id"`
	SubscriptionID int64 `json:"subscription_id"`
}
type EndingKitchenOwnerSubscriptionMessage struct {
	UserID         int64 `json:"user_id"`
	SubscriptionID int64 `json:"subscription_id"`
	DaysBeforeEnd  int   `json:"days_before_end"`
}

type NewKitchenOwnerSubscriptionMessage struct {
	UserID           int64     `json:"user_id"`
	SubscribeID      int64     `json:"subscribe_id"`
	SubscribeEndDate time.Time `json:"subscribe_end_date"`
}

type AuditMessage struct {
	Timestamp time.Time              `json:"timestamp"`
	Action    string                 `json:"action"`
	Details   map[string]interface{} `json:"details"`
}
