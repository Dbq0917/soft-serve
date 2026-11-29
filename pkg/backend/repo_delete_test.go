package backend

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/soft-serve/pkg/access"
	"github.com/charmbracelet/soft-serve/pkg/config"
	"github.com/charmbracelet/soft-serve/pkg/db"
	"github.com/charmbracelet/soft-serve/pkg/lfs"
	"github.com/charmbracelet/soft-serve/pkg/proto"
	"github.com/charmbracelet/soft-serve/pkg/store"
	"github.com/matryer/is"
)

// deleteTestContext returns a context carrying the config, the stores, and
// the admin user, the way a real request context does.
func deleteTestContext(t *testing.T, be *Backend, cfg *config.Config) context.Context {
	t.Helper()
	is := is.New(t)
	ctx := context.Background()
	ctx = config.WithContext(ctx, cfg)
	ctx = db.WithContext(ctx, be.db)
	ctx = store.WithContext(ctx, be.store)
	admin, err := be.User(ctx, "admin")
	is.NoErr(err)
	return proto.WithUserContext(ctx, admin)
}

// addLFSObject records an LFS object for the repository and writes its
// content file, returning the object's oid and content path.
func addLFSObject(t *testing.T, be *Backend, cfg *config.Config, repoID int64) (string, string) {
	t.Helper()
	is := is.New(t)
	ctx := context.Background()

	oid := strings.Repeat("ab", 32)
	content := []byte("lfs content")
	is.NoErr(be.db.TransactionContext(ctx, func(tx *db.Tx) error {
		return be.store.CreateLFSObject(ctx, tx, repoID, oid, int64(len(content)))
	}))

	p := lfs.Pointer{Oid: oid, Size: int64(len(content))}
	file := filepath.Join(cfg.DataPath, "lfs", strconv.FormatInt(repoID, 10), "objects", filepath.FromSlash(p.RelativePath()))
	is.NoErr(os.MkdirAll(filepath.Dir(file), 0o755))
	is.NoErr(os.WriteFile(file, content, 0o644))
	return oid, file
}

// TestDeleteRepositoryCommitFailureLeavesRepositoryIntact injects a failure
// just before the delete transaction commits and verifies the repository
// survives whole: row, directory, and LFS objects all still in place, and
// the repository still readable.
func TestDeleteRepositoryCommitFailureLeavesRepositoryIntact(t *testing.T) {
	is := is.New(t)
	be, cfg := newTestBackend(t)
	ctx := deleteTestContext(t, be, cfg)

	r, err := be.CreateRepository(ctx, "repo", nil, proto.RepositoryOptions{})
	is.NoErr(err)
	_, lfsFile := addLFSObject(t, be, cfg, r.ID())

	injected := errors.New("injected commit failure")
	beforeDeleteCommit = func() error { return injected }
	t.Cleanup(func() { beforeDeleteCommit = nil })

	err = be.DeleteRepository(ctx, "repo")
	is.True(errors.Is(err, injected))

	// Nothing was reclaimed: the repository is still fully readable.
	if _, err := be.Repository(ctx, "repo"); err != nil {
		t.Fatalf("repository must survive a failed delete commit: %v", err)
	}
	is.Equal(be.AccessLevelForUser(ctx, "repo", nil), access.ReadOnlyAccess)
	is.True(be.repoPathExists("repo"))
	if _, err := os.Stat(lfsFile); err != nil {
		t.Fatalf("lfs object must survive a failed delete commit: %v", err)
	}
	is.NoErr(be.db.TransactionContext(ctx, func(tx *db.Tx) error {
		objs, err := be.store.GetLFSObjects(ctx, tx, r.ID())
		is.NoErr(err)
		is.Equal(len(objs), 1)
		return nil
	}))

	// With the failure gone, deleting works.
	beforeDeleteCommit = nil
	is.NoErr(be.DeleteRepository(ctx, "repo"))
}

// TestDeleteRepositoryReclaimsAsynchronously verifies that deleting a
// repository makes it invisible immediately, while the directory and the
// LFS objects are reclaimed afterwards by the reaper.
func TestDeleteRepositoryReclaimsAsynchronously(t *testing.T) {
	is := is.New(t)
	be, cfg := newTestBackend(t)
	ctx := deleteTestContext(t, be, cfg)

	r, err := be.CreateRepository(ctx, "repo", nil, proto.RepositoryOptions{})
	is.NoErr(err)
	_, lfsFile := addLFSObject(t, be, cfg, r.ID())

	is.NoErr(be.DeleteRepository(ctx, "repo"))

	// Invisible the moment DeleteRepository returns, however much of the
	// storage is still around.
	_, err = be.Repository(ctx, "repo")
	is.True(errors.Is(err, proto.ErrRepoNotFound))
	repos, err := be.Repositories(ctx)
	is.NoErr(err)
	is.Equal(len(repos), 0)
	readable, _ := be.Readable(ctx, "repo", nil)
	is.True(readable == nil)

	// The reaper removes the LFS object, the directory, and finally the
	// row; the row going means the rest is done.
	waitFor(t, func() bool {
		reclaimed := false
		_ = be.db.TransactionContext(ctx, func(tx *db.Tx) error {
			_, err := be.store.GetDeletedRepoByName(ctx, tx, "repo")
			reclaimed = errors.Is(db.WrapError(err), db.ErrRecordNotFound)
			return nil
		})
		return reclaimed
	})
	is.True(!be.repoPathExists("repo"))
	if _, err := os.Stat(lfsFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("lfs object must be reclaimed, stat err: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cfg.DataPath, "lfs", strconv.FormatInt(r.ID(), 10))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("lfs directory must be reclaimed, stat err: %v", err)
	}
	is.NoErr(be.db.TransactionContext(ctx, func(tx *db.Tx) error {
		objs, err := be.store.GetLFSObjects(ctx, tx, r.ID())
		is.NoErr(err)
		is.Equal(len(objs), 0)
		return nil
	}))

	// The name is free again.
	is.Equal(be.AccessLevelForUser(ctx, "repo", nil), access.ReadOnlyAccess)
}

// TestReapDeletedReposAfterCrash verifies that a repository left marked
// deleted by a crashed process is reclaimed by the sweep of a backend
// started on the same data directory.
func TestReapDeletedReposAfterCrash(t *testing.T) {
	is := is.New(t)
	be, cfg := newTestBackend(t)
	ctx := deleteTestContext(t, be, cfg)

	r, err := be.CreateRepository(ctx, "repo", nil, proto.RepositoryOptions{})
	is.NoErr(err)
	_, lfsFile := addLFSObject(t, be, cfg, r.ID())

	// The crash lands after the mark commits, before anything is reclaimed.
	is.NoErr(be.db.TransactionContext(ctx, func(tx *db.Tx) error {
		return be.store.MarkRepoDeletedByName(ctx, tx, "repo")
	}))

	// A backend starting on the same data sweeps what the crash left
	// behind; the reaper's timer calls this same sweep.
	be2 := New(ctx, cfg, be.db, be.store)
	be2.reapDeletedRepos(ctx)

	is.True(!be.repoPathExists("repo"))
	if _, err := os.Stat(lfsFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("lfs object must be reclaimed, stat err: %v", err)
	}
	is.NoErr(be.db.TransactionContext(ctx, func(tx *db.Tx) error {
		_, err := be.store.GetDeletedRepoByName(ctx, tx, "repo")
		is.True(errors.Is(db.WrapError(err), db.ErrRecordNotFound))
		return nil
	}))
}

// waitFor polls cond until it holds, failing the test after a generous
// deadline.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within deadline")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
