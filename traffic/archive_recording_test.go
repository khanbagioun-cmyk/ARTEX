package traffic

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"
)

func archiveRecordingView(method, rawURL string) (requestView, responseView) {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic(err)
	}
	return requestView{method: method, url: u, proto: "HTTP/1.1", header: http.Header{}, body: []byte("request")},
		responseView{status: 200, header: http.Header{}, body: []byte("response")}
}

func TestTaskArchiveRecordingBarrierRejectsEveryLateExchangeWriter(t *testing.T) {
	tr, _ := openTraffic(t)
	const host = "archive-admission.example.test"
	seed, err := tr.RecordReplay(ReplayExchange{TaskID: 42, Method: "POST", URL: "https://" + host + "/before", Status: 200})
	if err != nil {
		t.Fatal(err)
	}
	release, err := tr.HoldTaskArchiveRecording(42, []string{"  " + host + "  "})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := tr.HoldTaskArchiveRecording(42, nil); err == nil {
		t.Fatal("duplicate archive recording hold was accepted")
	}
	if count, err := tr.ExportTaskArchive(42, []string{host}, t.TempDir()); err != nil || count != 1 {
		t.Fatalf("archive snapshot=(%d,%v), want the pre-hold exchange only", count, err)
	}

	for _, test := range []struct {
		name string
		call func() error
	}{
		{name: "owned replay", call: func() error {
			_, err := tr.RecordReplay(ReplayExchange{TaskID: 42, Method: "POST", URL: "https://elsewhere.example.test/late", Status: 200})
			return err
		}},
		{name: "unowned external on exported host", call: func() error {
			return tr.RecordExternal(ExternalExchange{Method: "GET", URL: "https://" + host + "/late", Status: 200})
		}},
		{name: "unowned HAR on exported host", call: func() error {
			_, err := tr.insertHARExchange(parsedHARExchange{
				id: "late-har", ts: 1, host: host, method: "GET",
				urlTemplate: "/late", rawURL: "https://" + host + "/late", status: 200,
			})
			return err
		}},
		{name: "task wire", call: func() error {
			_, err := tr.RecordWireExchange(WireExchange{TaskID: "42", Method: "POST", URL: "https://elsewhere.example.test/late", Status: 200})
			return err
		}},
		{name: "unowned diagnostic wire on exported host", call: func() error {
			_, err := tr.RecordWireExchange(WireExchange{TaskID: "42", Method: "POST", URL: "https://" + host + "/late", Incomplete: true})
			return err
		}},
		{name: "stream handshake", call: func() error {
			rq, rs := archiveRecordingView("GET", "https://elsewhere.example.test/socket")
			_, err := tr.recordStreamStart(rq, rs, "websocket", nil, "42")
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := test.call(); !errors.Is(err, ErrTaskArchiveRecordingClosed) {
				t.Fatalf("late capture error=%v, want ErrTaskArchiveRecordingClosed", err)
			}
		})
	}
	rq, rs := archiveRecordingView("POST", "https://elsewhere.example.test/proxy")
	job, id, generation := tr.writeViews(rq, rs, nil, "42", 0)
	if job != nil || id != "" || generation != 0 {
		t.Fatalf("late proxy write was exposed to observers: job=%v id=%q generation=%d", job, id, generation)
	}

	other, err := tr.RecordReplay(ReplayExchange{TaskID: 43, Method: "POST", URL: "https://" + host + "/other", Status: 200})
	if err != nil {
		t.Fatalf("another task's explicitly owned evidence was blocked: %v", err)
	}
	if err := tr.RecordExternal(ExternalExchange{Method: "GET", URL: "https://unrelated.example.test/", Status: 200}); err != nil {
		t.Fatal(err)
	}
	stage, err := tr.StageDeleteHostsExactForArchive([]string{host}, 91, 42)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.Commit(); err != nil {
		t.Fatal(err)
	}
	if ok, err := tr.ExchangeExists(context.Background(), seed); err != nil || ok {
		t.Fatalf("pre-hold owned exchange remains after commit: ok=%v err=%v", ok, err)
	}
	if ok, err := tr.ExchangeExists(context.Background(), other); err != nil || !ok {
		t.Fatalf("another task's evidence was deleted: ok=%v err=%v", ok, err)
	}
	var unrelatedCount int
	if err := tr.db.QueryRow(`SELECT count(*) FROM exchanges WHERE host='unrelated.example.test'`).Scan(&unrelatedCount); err != nil || unrelatedCount != 1 {
		t.Fatalf("unrelated external capture count=%d err=%v, want 1", unrelatedCount, err)
	}

	release()
	release() // explicit idempotence, including an early return/defer path
	if _, err := tr.RecordReplay(ReplayExchange{TaskID: 42, Method: "POST", URL: "https://" + host + "/after", Status: 200}); err != nil {
		t.Fatalf("recorder did not reopen after archive finalization: %v", err)
	}
}
