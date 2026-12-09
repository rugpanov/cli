package zerobus

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestIngestExitCode(t *testing.T) {
	for code, want := range map[codes.Code]int{
		codes.InvalidArgument:  ExitInvalidInput,
		codes.NotFound:         ExitTableNotFound,
		codes.PermissionDenied: ExitNotAuthorized,
		codes.Unavailable:      ExitUnavailable,
		codes.Canceled:         1,
	} {
		err := fmt.Errorf("zerobus: IngestRecords: %w", status.Error(code, "x"))
		assert.Equal(t, want, ingestExitCode(err), code.String())
	}
}

func TestTokenErrorClassification(t *testing.T) {
	for oauthCode, want := range map[string]int{
		"invalid_client":                ExitCredentialsRejected,
		"invalid_authorization_details": ExitNotAuthorized,
		"server_error":                  1,
	} {
		e := &TokenError{Source: "flags", Table: "c.s.t", StatusCode: 401}
		_ = json.Unmarshal([]byte(`{"error":"`+oauthCode+`"}`), &e.oauth)
		assert.Equal(t, want, ingestExitCode(fmt.Errorf("headers provider: %w", e)), oauthCode)
	}
}

func TestWithExit(t *testing.T) {
	assert.NoError(t, WithExit(ExitConfig, nil))
	exitErr, ok := errors.AsType[*ExitError](fmt.Errorf("wrapped: %w", WithExit(ExitConfig, errors.New("x"))))
	assert.True(t, ok)
	assert.Equal(t, ExitConfig, exitErr.Code)
}
