package telemetry

import (
	"context"
	"errors"

	"connectrpc.com/connect/v2"
)

// Reason converts an error to the canonical bounded reason taxonomy.
func Reason(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline_exceeded"
	}
	var connectErr *connect.Error
	if errors.As(err, &connectErr) {
		switch connectErr.Code() {
		case connect.CodeInvalidArgument:
			return "invalid"
		case connect.CodeUnauthenticated:
			return "unauthenticated"
		case connect.CodePermissionDenied:
			return "permission_denied"
		case connect.CodeNotFound:
			return "not_found"
		case connect.CodeAlreadyExists, connect.CodeAborted, connect.CodeFailedPrecondition:
			return "conflict"
		case connect.CodeDeadlineExceeded:
			return "deadline_exceeded"
		case connect.CodeUnavailable, connect.CodeResourceExhausted:
			return "unavailable"
		case connect.CodeInternal, connect.CodeDataLoss:
			return "internal"
		case connect.CodeCanceled:
			return "canceled"
		default:
			return "other"
		}
	}
	return "other"
}
