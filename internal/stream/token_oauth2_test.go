package stream

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestOAuth2TokenSourceRefreshesInsidePlannedRotationWindow(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"tok-%d","token_type":"Bearer","expires_in":44}`, n)
	}))
	t.Cleanup(srv.Close)
	ts := &OAuth2TokenSource{TokenURL: srv.URL, ClientID: "id", ClientSecret: "secret"}
	first, _, err := ts.TokenWithExpiry(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := ts.TokenWithExpiry(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first != "tok-1" || second != "tok-2" || hits.Load() != 2 {
		t.Fatalf("tokens/hits = %q/%q/%d, want fresh tok-1/tok-2/2", first, second, hits.Load())
	}
}

func TestOAuth2TokenSourceCachesOutsidePlannedRotationWindow(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"cached","token_type":"Bearer","expires_in":46}`))
	}))
	t.Cleanup(srv.Close)
	ts := &OAuth2TokenSource{TokenURL: srv.URL, ClientID: "id", ClientSecret: "secret"}
	for i := 0; i < 2; i++ {
		if _, err := ts.Token(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if hits.Load() != 1 {
		t.Fatalf("token endpoint hits = %d, want one cached fetch", hits.Load())
	}
}
