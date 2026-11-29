package migrate

import (
	"context"

	"github.com/charmbracelet/soft-serve/pkg/db"
)

const (
	repoDeletedAtName    = "repo_deleted_at"
	repoDeletedAtVersion = 4
)

var repoDeletedAt = Migration{
	Name:    repoDeletedAtName,
	Version: repoDeletedAtVersion,
	Migrate: func(ctx context.Context, tx *db.Tx) error {
		return migrateUp(ctx, tx, repoDeletedAtVersion, repoDeletedAtName)
	},
	Rollback: func(ctx context.Context, tx *db.Tx) error {
		return migrateDown(ctx, tx, repoDeletedAtVersion, repoDeletedAtName)
	},
}
