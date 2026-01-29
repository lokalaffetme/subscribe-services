package repository

import (
	"TZ1/internal/repository/transactor"
	"context"
	"errors"

	"TZ1/internal/models"

	"gorm.io/gorm"
)

type userRepository struct {
	db transactor.DBProvider
}

func NewUserRepository(db transactor.DBProvider) UserRepository {
	return &userRepository{db: db}
}

var (
	ErrUserNotFound = errors.New("subscribe not found")
)

func (r *userRepository) Create(ctx context.Context, user *models.User) error {
	return r.db.Conn(ctx).WithContext(ctx).Create(user).Error
}

func (r *userRepository) GetByUserId(ctx context.Context, userId int64) (*models.User, error) {
	conn := r.db.Conn(ctx)
	var user models.User

	err := conn.WithContext(ctx).Where("user_id = ?", userId).First(&user).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrUserNotFound
		}
		return nil, err
	}
	return &user, nil
}

func (r *userRepository) UpdateBlockStatus(ctx context.Context, userID int64, blockStatus bool) error {
	conn := r.db.Conn(ctx)
	result := conn.WithContext(ctx).
		Model(&models.User{}).
		Where("user_id = ?", userID).
		Update("block_status", blockStatus)

	if result.Error != nil {
		return result.Error
	}

	if result.RowsAffected == 0 {
		return ErrUserNotFound
	}

	return nil
}
