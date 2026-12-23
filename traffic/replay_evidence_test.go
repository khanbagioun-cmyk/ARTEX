package traffic

import (
	"context"
	"strings"
	"testing"
)

func TestReplayResponseTruncationSurvivesArchiveRoundTrip(t *testing.T) {
	tr, _ := openTraffic(t)
	id, err := tr.RecordReplay(ReplayExchange{
		TaskID: 42, Method: "GET", URL: "https://truncated.example.test/proof", Status: 200, ContentType: "application/octet-stream",
		ReqHead: "GET /proof HTTP/1.1\n", RespHead: "HTTP/1.1 200 OK\n",
		Response: []byte("prefix"), ResponseLen: 100, ResponseTruncated: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	meta, err := tr.Meta(id)
	if err != nil || !meta.ResponseTruncated || meta.RespLen != 100 {
		t.Fatalf("recorded replay metadata = %+v, err=%v", meta, err)
	}
	search := scopedTrafficTool(t, tr.ScopedTools(func(context.Context) []int64 { return []int64{42} }), "traffic_search")
	if isErr, out := callScopedTrafficTool(t, context.Background(), search, `{"host":"truncated.example.test"}`); isErr || !strings.Contains(out, `"response_truncated":true`) {
		t.Fatalf("traffic_search dropped replay truncation marker: error=%v out=%q", isErr, out)
	}

	archive := t.TempDir()
	if n, err := tr.ExportTaskArchive(42, nil, archive); err != nil || n != 1 {
		t.Fatalf("archive export count=%d err=%v", n, err)
	}
	restored, _ := openTraffic(t)
	if n, err := restored.ImportArchive(archive); err != nil || n != 1 {
		t.Fatalf("archive import count=%d err=%v", n, err)
	}
	meta, err = restored.Meta(id)
	if err != nil || !meta.ResponseTruncated || meta.RespLen != 100 {
		t.Fatalf("restored replay metadata = %+v, err=%v", meta, err)
	}
}

func TestUpgradeLegacyReplayTruncationDefaultsFalse(t *testing.T) {
	dir := t.TempDir()
	old := openLegacyIndex(t, dir)
	if _, err := old.Exec(`ALTER TABLE exchanges DROP COLUMN response_truncated`); err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(`INSERT INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path)
VALUES('legacy',1,'legacy.example.test','GET','/','https://legacy.example.test/',200,'text/plain',0,2,'')`); err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(`INSERT INTO exchange_bodies(id,req_head,req_body,resp_head,resp_body) VALUES('legacy','GET /','','HTTP/1.1 200 OK','ok')`); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	tr, err := Open(dir, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	meta, err := tr.Meta("legacy")
	if err != nil || meta.ResponseTruncated {
		t.Fatalf("legacy replay metadata = %+v, err=%v", meta, err)
	}
}

func TestStageDeleteTaskPreservesSameHostReplayOwnedByOtherTask(t *testing.T) {
	tr, _ := openTraffic(t)
	base := ReplayExchange{
		Method: "POST", URL: "https://shared.example.test/proof", Status: 200, ContentType: "text/plain",
		ReqHead: "POST /proof HTTP/1.1\n", RespHead: "HTTP/1.1 200 OK\n",
		Request: []byte("owned-request"), Response: []byte("owned-response"),
	}
	owned := base
	owned.TaskID = 42
	ownedID, err := tr.RecordReplay(owned)
	if err != nil {
		t.Fatal(err)
	}
	other := base
	other.TaskID = 43
	other.URL = "https://shared.example.test/other-proof"
	other.Response = []byte("other-task-proof")
	otherID, err := tr.RecordReplay(other)
	if err != nil {
		t.Fatal(err)
	}

	stage, err := tr.StageDeleteTask(42, []string{"shared.example.test"})
	if err != nil {
		t.Fatal(err)
	}
	deleted := stage.Deleted()
	if err := stage.Commit(); err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Errorf("task cleanup deleted %d exchanges, want only its own exchange", deleted)
	}
	if ok, err := tr.ExchangeExists(context.Background(), ownedID); err != nil || ok {
		t.Errorf("owning task replay survived deletion: ok=%v err=%v", ok, err)
	}
	if ok, err := tr.ExchangeExistsForTask(context.Background(), 43, otherID); err != nil || !ok {
		t.Fatalf("same-host replay owned by another task was deleted: ok=%v err=%v", ok, err)
	}
	_, response, err := tr.Get(otherID)
	if err != nil || !strings.Contains(response, "other-task-proof") {
		t.Fatalf("other task's replay evidence is unreadable: response=%q err=%v", response, err)
	}
}

func TestStageDeleteArchivePreservesSameHostReplayOwnedByOtherTask(t *testing.T) {
	tr, _ := openTraffic(t)
	base := ReplayExchange{
		Method: "POST", URL: "https://archive-shared.example.test/proof", Status: 200, ContentType: "text/plain",
		ReqHead: "POST /proof HTTP/1.1\n", RespHead: "HTTP/1.1 200 OK\n",
		Request: []byte("archived-request"), Response: []byte("archived-response"),
	}
	owned := base
	owned.TaskID = 42
	ownedID, err := tr.RecordReplay(owned)
	if err != nil {
		t.Fatal(err)
	}
	other := base
	other.TaskID = 43
	other.URL = "https://archive-shared.example.test/other-proof"
	other.Response = []byte("other-task-archive-proof")
	otherID, err := tr.RecordReplay(other)
	if err != nil {
		t.Fatal(err)
	}

	stage, err := tr.StageDeleteHostsExactForArchive([]string{"archive-shared.example.test"}, 17, 42)
	if err != nil {
		t.Fatal(err)
	}
	deleted := stage.Deleted()
	if err := stage.Commit(); err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Errorf("archive cleanup deleted %d exchanges, want only its own exchange", deleted)
	}
	if ok, err := tr.ExchangeExists(context.Background(), ownedID); err != nil || ok {
		t.Errorf("owning task replay survived deletion: ok=%v err=%v", ok, err)
	}
	if ok, err := tr.ExchangeExistsForTask(context.Background(), 43, otherID); err != nil || !ok {
		t.Fatalf("archive deleted replay owned by another task: ok=%v err=%v", ok, err)
	}
	_, response, err := tr.Get(otherID)
	if err != nil || !strings.Contains(response, "other-task-archive-proof") {
		t.Fatalf("other task's replay evidence is unreadable after archive: response=%q err=%v", response, err)
	}
}

func TestRecoverCommittedArchivePreservesOtherTaskReplayOnSharedHost(t *testing.T) {
	tr, _ := openTraffic(t)
	base := ReplayExchange{
		Method: "POST", URL: "https://recover-shared.example.test/proof", Status: 200, ContentType: "text/plain",
		ReqHead: "POST /proof HTTP/1.1\n", RespHead: "HTTP/1.1 200 OK\n",
		Request: []byte("recover-request"), Response: []byte("recover-response"),
	}
	owned := base
	owned.TaskID = 42
	ownedID, err := tr.RecordReplay(owned)
	if err != nil {
		t.Fatal(err)
	}
	other := base
	other.TaskID = 43
	other.URL = "https://recover-shared.example.test/other-proof"
	other.Response = []byte("other-task-recovery-proof")
	otherID, err := tr.RecordReplay(other)
	if err != nil {
		t.Fatal(err)
	}

	stage, err := tr.StageDeleteHostsExactForArchive([]string{"recover-shared.example.test"}, 19, 42)
	if err != nil {
		t.Fatal(err)
	}
	simulateTrafficStageProcessExit(t, stage)
	if err := tr.RecoverHostDeleteStages(func(id, taskID int64) (bool, error) {
		return id == 19 && taskID == 42, nil
	}); err != nil {
		t.Fatal(err)
	}
	if ok, err := tr.ExchangeExists(context.Background(), ownedID); err != nil || ok {
		t.Errorf("archived task replay survived committed recovery: ok=%v err=%v", ok, err)
	}
	if ok, err := tr.ExchangeExistsForTask(context.Background(), 43, otherID); err != nil || !ok {
		t.Fatalf("committed recovery deleted another task's replay: ok=%v err=%v", ok, err)
	}
	_, response, err := tr.Get(otherID)
	if err != nil || !strings.Contains(response, "other-task-recovery-proof") {
		t.Fatalf("other task's replay evidence is unreadable after recovery: response=%q err=%v", response, err)
	}
}

func TestReplayEvidenceTaskScopeAndOwnedDeletion(t *testing.T) {
	tr, _ := openTraffic(t)
	base := ReplayExchange{
		Method: "POST", URL: "https://api.example.test/proof", Status: 200, ContentType: "text/plain",
		ReqHead: "POST /proof HTTP/1.1\nCookie: session=proof-secret\n", RespHead: "HTTP/1.1 200 OK\n",
		Request: []byte("proof-request"), Response: []byte("proof-response"),
	}
	for _, taskID := range []int64{0, -1} {
		input := base
		input.TaskID = taskID
		if _, err := tr.RecordReplay(input); err == nil {
			t.Fatalf("unowned replay with task %d was recorded", taskID)
		}
	}
	owned := base
	owned.TaskID = 42
	id, err := tr.RecordReplay(owned)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := tr.ExchangeExistsForTask(context.Background(), 42, id); err != nil || !ok {
		t.Fatalf("owning task cannot bind replay: ok=%v err=%v", ok, err)
	}
	if ok, err := tr.ExchangeExistsForTask(context.Background(), 43, id); err != nil || ok {
		t.Fatalf("foreign task can bind replay: ok=%v err=%v", ok, err)
	}

	get := scopedTrafficTool(t, tr.ScopedTools(func(context.Context) []int64 { return []int64{42} }), "traffic_get")
	if isErr, out := callScopedTrafficTool(t, context.Background(), get, `{"id":"`+id+`"}`); isErr || !strings.Contains(out, "proof-response") {
		t.Fatalf("owning task could not read replay: error=%v out=%q", isErr, out)
	}
	get = scopedTrafficTool(t, tr.ScopedTools(func(context.Context) []int64 { return []int64{43} }), "traffic_get")
	if isErr, out := callScopedTrafficTool(t, context.Background(), get, `{"id":"`+id+`"}`); !isErr || strings.Contains(out, "proof-secret") || strings.Contains(out, "proof-response") {
		t.Fatalf("foreign task read replay evidence: error=%v out=%q", isErr, out)
	}

	other := base
	other.TaskID = 43
	other.URL = "https://other.example.test/proof"
	otherID, err := tr.RecordReplay(other)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := tr.StageDeleteTask(42, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := stage.Deleted(); got != 1 {
		t.Fatalf("owned stage deleted %d exchanges, want 1", got)
	}
	if err := stage.Commit(); err != nil {
		t.Fatal(err)
	}
	if ok, err := tr.ExchangeExists(context.Background(), id); err != nil || ok {
		t.Fatalf("owned replay survived deletion: ok=%v err=%v", ok, err)
	}
	if ok, err := tr.ExchangeExistsForTask(context.Background(), 43, otherID); err != nil || !ok {
		t.Fatalf("other task's replay was deleted: ok=%v err=%v", ok, err)
	}
}
