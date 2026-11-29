package migrate

import (
	"context"

	"github.com/charmbracelet/soft-serve/pkg/db"
)

const (
	webhookQueueName    = "webhook_queue"
	webhookQueueVersion = 4
)

var webhookQueue = Migration{
	Name:    webhookQueueName,
	Version: webhookQueueVersion,
	Migrate: func(ctx context.Context, tx *db.Tx) error {
		return migrateUp(ctx, tx, webhookQueueVersion, webhookQueueName)
	},
	Rollback: func(ctx context.Context, tx *db.Tx) error {
		return migrateDown(ctx, tx, webhookQueueVersion, webhookQueueName)
	},
}
