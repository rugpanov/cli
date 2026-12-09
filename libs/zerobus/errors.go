package zerobus

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Exit codes of `databricks ingest`, one per failure class, so a
// script or an agent can branch without parsing the message. The command help
// lists them.
const (
	ExitConfig              = 10 // invalid or missing settings, such as the endpoint
	ExitNoCredentials       = 11 // the profile is not an OAuth M2M (service principal) profile
	ExitCredentialsRejected = 12 // the service principal's client ID or secret was rejected
	ExitNotAuthorized       = 13 // the service principal may not write to the table
	ExitTableNotFound       = 14 // the table doesn't exist
	ExitInvalidInput        = 15 // the input isn't valid JSON records, or the server rejected a record
	ExitPartiallyWritten    = 16 // some batches were written before a later batch failed
	ExitUnavailable         = 17 // the service stayed unavailable, throttled or unreachable after retries
)

// ExitError attaches an exit code to an error. The ingest command exits with it.
type ExitError struct {
	Code int
	Err  error
}

func (e *ExitError) Error() string { return e.Err.Error() }
func (e *ExitError) Unwrap() error { return e.Err }

// WithExit wraps err with an exit code; a nil err stays nil.
func WithExit(code int, err error) error {
	if err == nil {
		return nil
	}
	return &ExitError{Code: code, Err: err}
}

// ingestExitCode maps a failed batch to an exit code from the token error or
// the gRPC status that the SDK unary client returned.
func ingestExitCode(err error) int {
	if tokenErr, ok := errors.AsType[*TokenError](err); ok {
		return tokenErr.exitCode()
	}
	switch status.Code(err) {
	case codes.InvalidArgument, codes.OutOfRange, codes.FailedPrecondition:
		return ExitInvalidInput
	case codes.NotFound:
		return ExitTableNotFound
	case codes.PermissionDenied, codes.Unauthenticated:
		return ExitNotAuthorized
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded, codes.Aborted, codes.Internal:
		return ExitUnavailable
	default:
		return 1
	}
}
