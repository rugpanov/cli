// Package zerobus implements `databricks ingest`: records are sent in batches
// with the Zerobus SDK unary client, with a table-scoped OAuth token.
package zerobus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/databricks/cli/libs/auth"
	"github.com/databricks/cli/libs/auth/storage"
	"golang.org/x/oauth2"
)

// Credentials identify the service principal used to mint Zerobus tokens.
type Credentials struct {
	ClientID     string
	ClientSecret string
}

// TokenSource mints table-scoped Zerobus tokens with the OAuth client-credentials
// grant. With a Store, tokens are cached per workspace, service principal and
// table, in the same storage as the CLI's login tokens (the auth_storage
// setting), so repeated commands for one table don't each mint a new token.
//
// Zerobus only accepts tokens that carry the Zerobus audience and UC
// authorization_details for the target table. Those can only be requested when
// a token is first issued, so a normal user login token cannot be used.
type TokenSource struct {
	Host        string // workspace URL, e.g. https://my-ws.cloud.databricks.com
	WorkspaceID string
	Table       string // catalog.schema.table
	Creds       Credentials
	Source      string // where Creds came from, for error messages
	HTTPClient  *http.Client
	Store       storage.Store // optional token cache

	token string
	// Cached reports whether the current token came from the cache.
	Cached bool
}

// minTokenLifetime is how long a cached token must still be valid to be reused,
// so it doesn't expire in the middle of a command.
const minTokenLifetime = 5 * time.Minute

// cacheKey identifies a cached token. The prefix keeps Zerobus entries apart
// from the CLI's login tokens in the shared store.
func (s *TokenSource) cacheKey() string {
	return "zerobus|" + strings.TrimRight(s.Host, "/") + "|" + s.WorkspaceID + "|" + s.Creds.ClientID + "|" + s.Table
}

// Token returns the current token: from memory, then from the cache, and
// otherwise a newly minted one.
func (s *TokenSource) Token(ctx context.Context) (string, error) {
	if s.token != "" {
		return s.token, nil
	}
	if s.Store != nil {
		e, err := s.Store.Lookup(s.cacheKey())
		if err == nil && e.Token != nil && e.Token.AccessToken != "" && time.Until(e.Token.Expiry) > minTokenLifetime {
			s.token, s.Cached = e.Token.AccessToken, true
			return s.token, nil
		}
	}
	return s.Refresh(ctx)
}

// Refresh mints a new token. Called after the server rejects the current one.
func (s *TokenSource) Refresh(ctx context.Context) (string, error) {
	details, err := authorizationDetails(s.Table)
	if err != nil {
		return "", err
	}
	form := url.Values{
		"grant_type":            {"client_credentials"},
		"scope":                 {"all-apis"},
		"resource":              {fmt.Sprintf("api://databricks/workspaces/%s/zerobusDirectWriteApi", s.WorkspaceID)},
		"authorization_details": {details},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(s.Host, "/")+"/oidc/v1/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	// On a unified host the token endpoint is account-scoped unless the request
	// is routed to a workspace, and an account-scoped mint rejects the UC
	// authorization_details.
	req.Header.Set(auth.WorkspaceIDHeader, s.WorkspaceID)
	req.SetBasicAuth(s.Creds.ClientID, s.Creds.ClientSecret)
	hc := s.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", fmt.Errorf("minting Zerobus token: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		tokenErr := &TokenError{Source: s.Source, Table: s.Table, StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(body))}
		_ = json.Unmarshal(body, &tokenErr.oauth)
		return "", tokenErr
	}
	var r struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &r); err != nil || r.AccessToken == "" {
		return "", errors.New("minting Zerobus token: response has no access_token")
	}
	s.token, s.Cached = r.AccessToken, false
	if s.Store != nil && r.ExpiresIn > 0 {
		// Best effort: a failed cache write only means the next command mints again.
		_ = s.Store.Put(s.cacheKey(), storage.Entry{Token: &oauth2.Token{
			AccessToken: r.AccessToken,
			TokenType:   "Bearer",
			Expiry:      time.Now().Add(time.Duration(r.ExpiresIn) * time.Second),
		}})
	}
	return s.token, nil
}

// GetHeaders implements the SDK HeadersProvider, so a stream reuses this token
// instead of minting its own.
func (s *TokenSource) GetHeaders(ctx context.Context, tableName string) (map[string]string, error) {
	tok, err := s.Token(ctx)
	if err != nil {
		return nil, err
	}
	return map[string]string{"authorization": "Bearer " + tok, "x-databricks-zerobus-table-name": tableName}, nil
}

// Invalidate implements the SDK HeadersProvider: the server rejected the token,
// so it is dropped from memory and the cache, and the next GetHeaders mints again.
func (s *TokenSource) Invalidate(context.Context, string) {
	s.token, s.Cached = "", false
	if s.Store != nil {
		_ = s.Store.Delete(s.cacheKey())
	}
}

// authorizationDetails mirrors the request the Zerobus SDKs send (RFC 9396).
func authorizationDetails(table string) (string, error) {
	parts := strings.Split(table, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", fmt.Errorf("table must be in catalog.schema.table form, got %q", table)
	}
	details := []map[string]any{
		{"type": "unity_catalog_privileges", "privileges": []string{"USE CATALOG"}, "object_type": "CATALOG", "object_full_path": parts[0]},
		{"type": "unity_catalog_privileges", "privileges": []string{"USE SCHEMA"}, "object_type": "SCHEMA", "object_full_path": parts[0] + "." + parts[1]},
		{"type": "unity_catalog_privileges", "privileges": []string{"SELECT", "MODIFY"}, "object_type": "TABLE", "object_full_path": table, "operations": []string{"zerobuswrite"}},
	}
	b, err := json.Marshal(details)
	return string(b), err
}

// WorkspaceIDFromEndpoint reads the workspace ID from the first label of the
// Zerobus host (https://<workspace-id>.zerobus.<region>...), as the SDK does.
func WorkspaceIDFromEndpoint(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" {
		return "", fmt.Errorf("invalid Zerobus endpoint %q", endpoint)
	}
	id, _, _ := strings.Cut(u.Hostname(), ".")
	if id == "" || strings.Trim(id, "0123456789") != "" {
		return "", fmt.Errorf("the Zerobus endpoint %q does not start with a numeric workspace ID", endpoint)
	}
	return id, nil
}

// OAuth error codes from the token endpoint.
// See https://datatracker.ietf.org/doc/html/rfc6749#section-5.2 and RFC 9396.
const (
	oauthInvalidClient               = "invalid_client"
	oauthInvalidAuthorizationDetails = "invalid_authorization_details"
)

// TokenError is a rejected Zerobus token request.
type TokenError struct {
	Source     string
	Table      string
	StatusCode int
	Body       string
	oauth      struct {
		Code        string `json:"error"`
		Description string `json:"error_description"`
	}
}

func (e *TokenError) Error() string {
	switch e.oauth.Code {
	case oauthInvalidClient:
		return fmt.Sprintf("the service principal credentials from %s were rejected: the client ID or secret is wrong, or the secret expired (%s)", e.Source, e.oauth.Description)
	case oauthInvalidAuthorizationDetails:
		return fmt.Sprintf("the service principal (credentials from %s) may not write to %s, or the table doesn't exist: check the table name, and ask the table owner to grant the service principal USE CATALOG, USE SCHEMA, SELECT and MODIFY (%s)", e.Source, e.Table, e.oauth.Description)
	}
	return fmt.Sprintf("minting Zerobus token: HTTP %d: %s", e.StatusCode, e.Body)
}

func (e *TokenError) exitCode() int {
	switch e.oauth.Code {
	case oauthInvalidClient:
		return ExitCredentialsRejected
	case oauthInvalidAuthorizationDetails:
		return ExitNotAuthorized
	}
	return 1
}
