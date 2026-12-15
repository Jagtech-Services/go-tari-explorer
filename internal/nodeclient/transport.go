package nodeclient

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IsTransportFailure reports whether every cause is a context or gRPC
// deadline, or optionally an unavailable peer. A joined validation error
// must prevent retrying that read even when its context also expired.
func IsTransportFailure(err error, allowUnavailable bool) bool {
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		parts := e.Unwrap()
		for _, part := range parts {
			if !IsTransportFailure(part, allowUnavailable) {
				return false
			}
		}
		return len(parts) > 0
	case interface{ Unwrap() error }:
		return IsTransportFailure(e.Unwrap(), allowUnavailable)
	}
	code := status.Code(err)
	return errors.Is(err, context.DeadlineExceeded) || code == codes.DeadlineExceeded || allowUnavailable && code == codes.Unavailable
}
