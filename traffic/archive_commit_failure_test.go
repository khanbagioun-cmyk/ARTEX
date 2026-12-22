package traffic

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestFailedArchiveCommitPreservesRecoveryJournal(t *testing.T) {
	for _, test := range []struct {
		name      string
		committed bool
	}{
		{name: "finish deletion", committed: true},
		{name: "restore traffic after archive restore", committed: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			tr, err := Open(root, "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer tr.Close()
			const host = "commit-failure.example.test"
			insertArchiveRecoveryExchange(t, tr, "commit-failure", host)
			legacy := filepath.Join(root, sanitize(host))
			if err := os.MkdirAll(legacy, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(legacy, "request.http"), []byte("request"), 0o600); err != nil {
				t.Fatal(err)
			}
			releaseRecording, err := tr.HoldTaskArchiveRecording(42, []string{host})
			if err != nil {
				t.Fatal(err)
			}
			defer releaseRecording()
			stage, err := tr.StageDeleteHostsExactForArchive([]string{host}, 91, 42)
			if err != nil {
				t.Fatal(err)
			}
			// Enter the commit-error branch with the transaction already rolled back.
			// Keeping SQLite live lets the test execute the preserved recovery path.
			if err := stage.tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := stage.Commit(); err == nil {
				t.Fatal("completed transaction unexpectedly committed successfully")
			}
			if _, err := os.Stat(filepath.Join(stage.stageDir, hostDeleteStageJournalName)); err != nil {
				t.Fatalf("failed archive commit discarded its recovery journal: %v", err)
			}
			// The archive server releases its local defer after Commit reports an error.
			// Deletion is not final, however, until its journal is recovered.
			releaseRecording()
			if _, err := tr.RecordReplay(ReplayExchange{TaskID: 42, Method: "POST", URL: "https://replay-only.example.test/late", Status: 200}); !errors.Is(err, ErrTaskArchiveRecordingClosed) {
				t.Fatalf("recording reopened before committed deletion recovery: %v", err)
			}
			recovered := tr
			if err := recovered.RecoverHostDeleteStages(func(id, taskID int64) (bool, error) {
				return test.committed && id == 91 && taskID == 42, nil
			}); err != nil {
				t.Fatal(err)
			}
			if ok, err := recovered.ExchangeExists(context.Background(), "commit-failure"); err != nil || ok == test.committed {
				t.Fatalf("recovery exchange existence=%v, committed=%v err=%v", ok, test.committed, err)
			}
			_, err = os.Stat(legacy)
			if test.committed && !os.IsNotExist(err) {
				t.Fatalf("committed legacy tree remains after recovery: %v", err)
			}
			if !test.committed && err != nil {
				t.Fatalf("restored legacy tree is missing after rollback: %v", err)
			}
			if _, err := tr.RecordReplay(ReplayExchange{TaskID: 42, Method: "POST", URL: "https://after-recovery.example.test/", Status: 200}); err != nil {
				t.Fatalf("recording stayed closed after completed recovery: %v", err)
			}
		})
	}
}
