package transactor

import (
	"context"
	"fmt"

	"gorm.io/gorm"
)

type DBProvider interface {
	Conn(ctx context.Context) *gorm.DB
	Do(ctx context.Context, action func(context.Context) error) error
}

type Transactor struct {
	conn *gorm.DB
}

func New(conn *gorm.DB) *Transactor {
	return &Transactor{conn: conn}
}

type ctxDB struct{}

func (h *Transactor) Conn(ctx context.Context) *gorm.DB {
	tx, ok := ctx.Value(ctxDB{}).(*gorm.DB)
	if tx == nil || !ok {
		return h.conn
	}
	return tx
}

func (h *Transactor) Do(ctx context.Context,
	action func(context.Context) error,
) error {

	tx := h.conn.Begin()
	if tx.Error != nil {
		return fmt.Errorf(tx.Error.Error())
	}

	defer tx.Rollback()

	if err := action(context.WithValue(ctx, ctxDB{}, tx)); err != nil {
		return err
	}

	tx.Commit()
	return nil
}
