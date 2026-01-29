package models

type User struct {
	ID          int64 `gorm:"primaryKey;column:id"`
	UserID      int64 `gorm:"uniqueIndex;column:user_id"`
	Role        int   `gorm:"column:role"`
	BlockStatus bool  `gorm:"column:block_status"`
}

func (User) TableName() string {
	return "users"
}
