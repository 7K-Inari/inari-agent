package telemetry

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect/v2"
)

func TestReasonTaxonomy(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "success", want: "none"},
		{name: "canceled", err: context.Canceled, want: "canceled"},
		{name: "deadline", err: context.DeadlineExceeded, want: "deadline_exceeded"},
		{name: "invalid", err: connect.NewError(connect.CodeInvalidArgument, "raw value"), want: "invalid"},
		{name: "unauthenticated", err: connect.NewError(connect.CodeUnauthenticated, "raw token"), want: "unauthenticated"},
		{name: "permission", err: connect.NewError(connect.CodePermissionDenied, "raw subject"), want: "permission_denied"},
		{name: "not found", err: connect.NewError(connect.CodeNotFound, "raw cluster"), want: "not_found"},
		{name: "conflict", err: connect.NewError(connect.CodeAlreadyExists, "raw command"), want: "conflict"},
		{name: "unavailable", err: connect.NewError(connect.CodeUnavailable, "raw url"), want: "unavailable"},
		{name: "internal", err: connect.NewError(connect.CodeInternal, "raw error"), want: "internal"},
		{name: "unknown", err: errors.New("raw error"), want: "other"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := Reason(test.err); got != test.want {
				t.Fatalf("Reason() = %q, want %q", got, test.want)
			}
		})
	}
}
