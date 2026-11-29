package backend

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/charmbracelet/soft-serve/pkg/config"
	"github.com/charmbracelet/soft-serve/pkg/db"
	"github.com/charmbracelet/soft-serve/pkg/db/migrate"
	"github.com/charmbracelet/soft-serve/pkg/proto"
	"github.com/charmbracelet/soft-serve/pkg/store"
	"github.com/charmbracelet/soft-serve/pkg/store/database"
	"github.com/matryer/is"
	"modernc.org/sqlite"
)

// failNextCommit, once armed, makes the next COMMIT on any sqlite
// connection fail, simulating the final database write of a rename not
// completing after the repository directory has moved.
var failNextCommit atomic.Bool

func init() {
	sqlite.RegisterConnectionHook(func(conn sqlite.ExecQuerierContext, _ string) error {
		if hr, ok := conn.(sqlite.HookRegisterer); ok {
			hr.RegisterCommitHook(func() int32 {
				if failNextCommit.CompareAndSwap(true, false) {
					return 1
				}
				return 0
			})
		}
		return nil
	})
}

// TestRenameRepositoryCommitFailureKeepsAName renames a repository while the
// final database write fails, and verifies the repository still answers to
// at least one name afterwards rather than both going missing.
func TestRenameRepositoryCommitFailureKeepsAName(t *testing.T) {
	is := is.New(t)

	dp := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.DataPath = dp
	cfg.DB.Driver = "sqlite"
	cfg.DB.DataSource = dp + "/test.db"

	ctx := config.WithContext(context.Background(), cfg)
	dbx, err := db.Open(ctx, cfg.DB.Driver, cfg.DB.DataSource)
	is.NoErr(err)
	t.Cleanup(func() { dbx.Close() }) //nolint:errcheck

	is.NoErr(migrate.Migrate(ctx, dbx))
	dbstore := database.New(ctx, dbx)
	ctx = store.WithContext(ctx, dbstore)
	ctx = db.WithContext(ctx, dbx)
	be := New(ctx, cfg, dbx, dbstore)

	owner, err := be.CreateUser(ctx, "owner", proto.UserOptions{})
	is.NoErr(err)
	ctx = proto.WithUserContext(ctx, owner)

	_, err = be.CreateRepository(ctx, "old", owner, proto.RepositoryOptions{})
	is.NoErr(err)

	// The directory moves, then the commit of the new name fails.
	failNextCommit.Store(true)
	err = be.RenameRepository(ctx, "old", "new")
	is.True(err != nil)

	// At least one name still opens the repository.
	_, oldErr := be.Repository(ctx, "old")
	_, newErr := be.Repository(ctx, "new")
	is.True(oldErr == nil || newErr == nil)

	// The failed write rolled back, so the old name is the one that works.
	is.NoErr(oldErr)
	is.True(errors.Is(newErr, proto.ErrRepoNotFound))

	// Retrying without the failure completes the rename.
	is.NoErr(be.RenameRepository(ctx, "old", "new"))
	_, err = be.Repository(ctx, "new")
	is.NoErr(err)
	_, err = be.Repository(ctx, "old")
	is.True(errors.Is(err, proto.ErrRepoNotFound))
}
