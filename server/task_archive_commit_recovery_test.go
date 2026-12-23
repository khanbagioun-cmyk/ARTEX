package server

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	pgdb "github.com/Autumn-27/artex/db"
	"github.com/Autumn-27/artex/sandbox"
	"github.com/Autumn-27/artex/traffic"
	"modernc.org/sqlite"
)

func TestTaskArchiveCommitFailureRecoversDuringSameProcessRestore(t *testing.T) {
	s, _, id, _ := newArchiveSandboxFixture(t)
	client := &archiveSandboxClient{deleteFn: func(context.Context, string) error { return nil }}
	s.sandboxClient = client
	s.engine.SetSandbox(client, sandbox.ModeRequired, s.m.dir)
	tr, err := traffic.Open(filepath.Join(s.m.dir, "traffic"), ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	s.m.traffic = tr
	host := "archive-commit-recovery.example.test"
	seedID, err := tr.RecordReplay(traffic.ReplayExchange{
		TaskID: id, Method: "POST", URL: "https://" + host + "/before", Status: 200, Response: []byte("preserved"),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Interpose only this test-owned driver connection, not production or other
	// tests' SQLite connections. Keep the pool unrestricted for recovery and GC.
	db := tr.DB()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var rejectCommit, commitRejected atomic.Bool
	rejectCommit.Store(true)
	if err := conn.Raw(func(driverConn any) error {
		hooks, ok := driverConn.(sqlite.HookRegisterer)
		if !ok {
			return errors.New("SQLite driver does not expose commit hooks")
		}
		hooks.RegisterCommitHook(func() int32 {
			if !rejectCommit.CompareAndSwap(true, false) {
				return 0
			}
			commitRejected.Store(true)
			return 1
		})
		return nil
	}); err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}

	job, err := s.m.pg.QueueTaskArchive(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.runOneTaskArchiveJob(); err != nil {
		t.Fatalf("archive failed before its Traffic cleanup could be recovered: %v", err)
	}
	if !commitRejected.Load() || rejectCommit.Load() {
		t.Fatal("archive did not exercise exactly the injected Traffic commit failure")
	}
	archived, err := s.m.pg.GetTaskArchive(job.ID)
	if err != nil || archived == nil || archived.State != pgdb.ArchiveReady {
		t.Fatalf("archive package/database did not commit: %+v, %v", archived, err)
	}
	if live, err := s.m.pg.GetTask(id); err != nil || live != nil {
		t.Fatalf("archived task unexpectedly remains live: %+v, %v", live, err)
	}
	if ok, err := tr.ExchangeExists(context.Background(), seedID); err != nil || !ok {
		t.Fatalf("injected commit failed to roll back the pre-recovery hot row: ok=%v err=%v", ok, err)
	}
	if _, err := tr.RecordReplay(traffic.ReplayExchange{
		TaskID: id, Method: "POST", URL: "https://" + host + "/before-recovery", Status: 200,
	}); !errors.Is(err, traffic.ErrTaskArchiveRecordingClosed) {
		t.Fatalf("recording reopened with recovery still pending: %v", err)
	}

	if _, err := s.m.pg.QueueTaskArchiveRestore(job.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.runOneTaskArchiveJob(); err != nil {
		t.Fatalf("same-process restore: %v", err)
	}
	if restored, err := s.m.pg.GetTask(id); err != nil || restored == nil || restored.Paused != true {
		t.Fatalf("restored paused task: %+v, %v", restored, err)
	}
	if ok, err := tr.ExchangeExists(context.Background(), seedID); err != nil || !ok {
		t.Fatalf("restoration lost original replay evidence: ok=%v err=%v", ok, err)
	}
	newID, err := tr.RecordReplay(traffic.ReplayExchange{
		TaskID: id, Method: "POST", URL: "https://" + host + "/after-restore", Status: 200, Response: []byte("new"),
	})
	if err != nil {
		t.Fatalf("same-process restore did not recover recording: %v", err)
	}
	if ok, err := tr.ExchangeExists(context.Background(), newID); err != nil || !ok {
		t.Fatalf("post-restoration evidence was not durably recorded: ok=%v err=%v", ok, err)
	}
}
