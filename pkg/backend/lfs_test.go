package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/charmbracelet/soft-serve/pkg/config"
	"github.com/charmbracelet/soft-serve/pkg/db"
	"github.com/charmbracelet/soft-serve/pkg/lfs"
	"github.com/charmbracelet/soft-serve/pkg/proto"
	"github.com/matryer/is"
)

type lfsRegressionClient struct {
	batches   [][]lfs.Pointer
	failedOID string
	callbacks int
}

func (c *lfsRegressionClient) Download(_ context.Context, objects []lfs.Pointer, callback lfs.DownloadCallback) error {
	c.batches = append(c.batches, append([]lfs.Pointer(nil), objects...))
	for _, p := range objects {
		c.callbacks++
		if p.Oid == c.failedOID {
			if err := callback(p, nil, errors.New("object unavailable upstream")); err != nil {
				return err
			}
			continue
		}
		if err := callback(p, io.NopCloser(strings.NewReader(p.Oid)), nil); err != nil {
			return err
		}
	}
	return nil
}

func (*lfsRegressionClient) Upload(context.Context, []lfs.Pointer, lfs.UploadCallback) error {
	panic("unexpected upload")
}

func TestLFSRegressionDownloadsFinalBatch(t *testing.T) {
	is := is.New(t)
	be, cfg := newTestBackend(t)
	ctx := config.WithContext(context.Background(), cfg)

	repo, err := be.CreateRepository(ctx, "lfs-final-batch", nil, proto.RepositoryOptions{})
	is.NoErr(err)

	pointers := newLFSRegressionPointers(37)
	commitLFSRegressionPointers(t, be.repoPath("lfs-final-batch"), pointers)

	client := &lfsRegressionClient{}
	is.NoErr(StoreRepoMissingLFSObjects(ctx, repo, be.db, be.store, client))

	is.Equal(len(client.batches), 2)
	is.Equal(len(client.batches[0]), 20)
	is.Equal(len(client.batches[1]), 17)
	assertLFSRegressionObjects(t, ctx, be, cfg, repo, pointers, "")
}

func TestLFSRegressionContinuesBatchAfterObjectError(t *testing.T) {
	is := is.New(t)
	be, cfg := newTestBackend(t)
	ctx := config.WithContext(context.Background(), cfg)

	repo, err := be.CreateRepository(ctx, "lfs-failed-object", nil, proto.RepositoryOptions{})
	is.NoErr(err)

	pointers := newLFSRegressionPointers(37)
	failed := pointers[0]
	commitLFSRegressionPointers(t, be.repoPath("lfs-failed-object"), pointers)

	client := &lfsRegressionClient{failedOID: failed.Oid}
	err = StoreRepoMissingLFSObjects(ctx, repo, be.db, be.store, client)
	is.True(err != nil)
	is.True(strings.Contains(err.Error(), failed.Oid))

	is.Equal(len(client.batches), 2)
	is.Equal(len(client.batches[0]), 20)
	is.Equal(len(client.batches[1]), 17)
	is.Equal(client.callbacks, len(pointers))
	assertLFSRegressionObjects(t, ctx, be, cfg, repo, pointers, failed.Oid)
}

func TestLFSRegressionRemovesStaleRowWhenDownloadFails(t *testing.T) {
	is := is.New(t)
	be, cfg := newTestBackend(t)
	ctx := config.WithContext(context.Background(), cfg)

	repo, err := be.CreateRepository(ctx, "lfs-stale-row", nil, proto.RepositoryOptions{})
	is.NoErr(err)

	pointers := newLFSRegressionPointers(1)
	commitLFSRegressionPointers(t, be.repoPath("lfs-stale-row"), pointers)
	is.NoErr(be.store.CreateLFSObject(ctx, be.db, repo.ID(), pointers[0].Oid, pointers[0].Size))

	client := &lfsRegressionClient{failedOID: pointers[0].Oid}
	is.True(StoreRepoMissingLFSObjects(ctx, repo, be.db, be.store, client) != nil)
	assertLFSRegressionObjects(t, ctx, be, cfg, repo, pointers, pointers[0].Oid)
}

func newLFSRegressionPointers(n int) []lfs.Pointer {
	pointers := make([]lfs.Pointer, n)
	for i := range pointers {
		oid := fmt.Sprintf("%064x", i+1)
		pointers[i] = lfs.Pointer{Oid: oid, Size: int64(len(oid))}
	}
	return pointers
}

func commitLFSRegressionPointers(t *testing.T, repoPath string, pointers []lfs.Pointer) {
	t.Helper()

	run := func(input string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoPath
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		cmd.Stdin = strings.NewReader(input)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v: %s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}

	var tree strings.Builder
	for i, p := range pointers {
		blob := run(p.String(), "hash-object", "-w", "--stdin")
		fmt.Fprintf(&tree, "100644 blob %s\tfile-%03d.lfs\n", blob, i)
	}
	commit := run("", "commit-tree", run(tree.String(), "mktree"), "-m", "LFS pointers")
	run("", "update-ref", "refs/heads/main", commit)
}

func assertLFSRegressionObjects(t *testing.T, ctx context.Context, be *Backend, cfg *config.Config, repo proto.Repository, pointers []lfs.Pointer, failedOID string) {
	t.Helper()
	is := is.New(t)

	objs, err := be.store.GetLFSObjects(ctx, be.db, repo.ID())
	is.NoErr(err)
	expected := len(pointers)
	if failedOID != "" {
		expected--
	}
	is.Equal(len(objs), expected)

	root := filepath.Join(cfg.DataPath, "lfs", strconv.FormatInt(repo.ID(), 10), "objects")
	for _, p := range pointers {
		filePath := filepath.Join(root, path.Join(p.RelativePath()))
		_, statErr := os.Stat(filePath)
		if p.Oid == failedOID {
			is.True(errors.Is(statErr, os.ErrNotExist))
			_, err := be.store.GetLFSObjectByOid(ctx, be.db, repo.ID(), p.Oid)
			is.True(errors.Is(err, db.ErrRecordNotFound))
			continue
		}

		is.NoErr(statErr)
		content, err := os.ReadFile(filePath)
		is.NoErr(err)
		is.Equal(string(content), p.Oid)
		_, err = be.store.GetLFSObjectByOid(ctx, be.db, repo.ID(), p.Oid)
		is.NoErr(err)
	}
}
