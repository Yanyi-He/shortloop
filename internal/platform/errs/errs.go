// Package errs builds the typed domain errors that cross Kitex boundaries.
package errs

import (
	"errors"
	"net/http"

	"github.com/Yanyi-He/shortloop/kitex_gen/base"
)

func New(status int, code, message string) *base.ServiceError {
	return &base.ServiceError{Code: code, Message: message, HttpStatus: int32(status)}
}

func Invalid(code, message string) *base.ServiceError {
	return New(http.StatusBadRequest, code, message)
}

func NotFound(message string) *base.ServiceError {
	return New(http.StatusNotFound, "not_found", message)
}

func Forbidden(message string) *base.ServiceError {
	return New(http.StatusForbidden, "permission_denied", message)
}

func Conflict(code, message string) *base.ServiceError {
	return New(http.StatusConflict, code, message)
}

func TooMany(code, message string) *base.ServiceError {
	return New(http.StatusTooManyRequests, code, message)
}

func Unavailable(code, message string) *base.ServiceError {
	return New(http.StatusServiceUnavailable, code, message)
}

// As extracts a ServiceError from any error chain.
func As(err error) (*base.ServiceError, bool) {
	var se *base.ServiceError
	if errors.As(err, &se) {
		return se, true
	}
	return nil, false
}

// Is reports whether err is a ServiceError with the given code.
func Is(err error, code string) bool {
	se, ok := As(err)
	return ok && se.Code == code
}
