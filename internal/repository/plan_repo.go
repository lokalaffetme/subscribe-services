package repository

import (
	"TZ1/internal/models"
	"TZ1/internal/repository/transactor"
	"context"
	"errors"

	"gorm.io/gorm"
)

type planRepository struct {
	db transactor.DBProvider
}

func NewPlanRepository(db transactor.DBProvider) PlanRepository {
	return &planRepository{db: db}
}

var (
	ErrPlanNotFound = errors.New("plan not found")
)

// for admin
func (r *planRepository) Create(ctx context.Context, plan *models.Plan) error {
	return r.db.Conn(ctx).WithContext(ctx).Create(plan).Error
}

func (r *planRepository) GetByID(ctx context.Context, id int64) (*models.Plan, error) {
	conn := r.db.Conn(ctx)
	var plan models.Plan
	err := conn.WithContext(ctx).First(&plan, id).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrPlanNotFound
		}
		return nil, err
	}
	return &plan, nil
}

func (r *planRepository) GetAll(ctx context.Context) ([]*models.Plan, error) {
	conn := r.db.Conn(ctx)
	var plans []*models.Plan
	err := conn.WithContext(ctx).Order("id ASC").Find(&plans).Error
	if err != nil {
		return nil, err
	}
	return plans, nil
}

// for admin
func (r *planRepository) Update(ctx context.Context, plan *models.Plan) error {
	conn := r.db.Conn(ctx)
	result := conn.WithContext(ctx).
		Model(&models.Plan{}).
		Where("id = ?", plan.ID).
		Updates(plan)

	if result.Error != nil {
		return result.Error
	}

	if result.RowsAffected == 0 {
		return ErrPlanNotFound
	}

	return nil
}

// for admin
func (r *planRepository) Delete(ctx context.Context, id int64) error {
	conn := r.db.Conn(ctx)
	result := conn.WithContext(ctx).Delete(&models.Plan{}, id)
	if result.Error != nil {
		return result.Error
	}

	if result.RowsAffected == 0 {
		return ErrPlanNotFound
	}

	return nil
}
