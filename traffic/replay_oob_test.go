package traffic

import (
	"testing"

	"github.com/Autumn-27/artex/oob"
)

func TestRecordReplayCorrelatesBuiltInOOBAfterEarlyCallback(t *testing.T) {
	tr, _ := openTraffic(t)
	store, err := oob.NewStoreWithSecret("https://callbacks.example.test", []byte("replay-oob-test"))
	if err != nil {
		t.Fatal(err)
	}
	tr.SetOOBStore(store)
	probe, err := store.Allocate("42", 71, "ssrf")
	if err != nil {
		t.Fatal(err)
	}
	early, ok := store.RecordCallback(probe.Token, "GET", "/oob/"+probe.Token, "203.0.113.10:1234")
	if !ok || early.OriginExchangeID != "" {
		t.Fatalf("early callback unexpectedly has an origin: %+v, ok=%v", early, ok)
	}

	id, err := tr.RecordReplay(ReplayExchange{
		TaskID: 42, Method: "POST", URL: "https://app.replay-oob.example.test:8443/hook?id=7",
		Status: 200, ContentType: "text/plain",
		ReqHead:  "POST /hook?id=7 HTTP/1.1\nX-Probe: prefix-" + probe.Token + "-suffix\n",
		RespHead: "HTTP/1.1 200 OK\n",
		Request:  []byte("replay-request"), Response: []byte("replay-response"),
	})
	if err != nil {
		t.Fatal(err)
	}
	interactions := store.Interactions("42")
	if len(interactions) != 1 {
		t.Fatalf("interactions = %+v, want the early callback", interactions)
	}
	got := interactions[0]
	if got.ID != early.ID || got.OriginExchangeID != id || got.OriginURL != "https://app.replay-oob.example.test:8443/hook?id=7" ||
		got.OriginHost != "app.replay-oob.example.test:8443" || got.OriginMethod != "POST" || got.OriginTemplate != "/hook" {
		t.Fatalf("replay did not complete exact early-callback correlation: %+v, exchange=%q", got, id)
	}
}
