package zerobus

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/databricks/cli/libs/auth/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

func TestTokenSourceCachesPerTable(t *testing.T) {
	mints := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mints++
		_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":3600}`))
	}))
	defer srv.Close()
	store := storage.NewMemoryStore()
	newSource := func(table string) *TokenSource {
		return &TokenSource{Host: srv.URL, WorkspaceID: "1", Table: table, Creds: Credentials{ClientID: "id", ClientSecret: "s"}, Store: store}
	}
	ctx := t.Context()

	a := newSource("c.s.t")
	_, err := a.Token(ctx)
	require.NoError(t, err)
	assert.False(t, a.Cached)

	b := newSource("c.s.t")
	_, err = b.Token(ctx)
	require.NoError(t, err)
	assert.True(t, b.Cached)
	assert.Equal(t, 1, mints)

	c := newSource("c.s.other")
	_, err = c.Token(ctx)
	require.NoError(t, err)
	assert.False(t, c.Cached)
	assert.Equal(t, 2, mints)

	b.Invalidate(ctx, "c.s.t")
	d := newSource("c.s.t")
	_, err = d.Token(ctx)
	require.NoError(t, err)
	assert.False(t, d.Cached)
	assert.Equal(t, 3, mints)
}

func TestTokenSourceSkipsNearlyExpiredToken(t *testing.T) {
	mints := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mints++
		_, _ = w.Write([]byte(`{"access_token":"fresh","expires_in":3600}`))
	}))
	defer srv.Close()
	store := storage.NewMemoryStore()
	s := &TokenSource{Host: srv.URL, WorkspaceID: "1", Table: "c.s.t", Creds: Credentials{ClientID: "id"}, Store: store}
	require.NoError(t, store.Put(s.cacheKey(), storage.Entry{Token: &oauth2.Token{AccessToken: "old", Expiry: time.Now().Add(time.Minute)}}))
	tok, err := s.Token(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "fresh", tok)
	assert.Equal(t, 1, mints)
}
