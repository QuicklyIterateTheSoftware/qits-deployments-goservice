package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
)

// HTTPError maps cleanly to Java's PdExceptionMapper JSON envelope {"message": "..."}.
type HTTPError struct {
	Status  int
	Message string
}

func (e *HTTPError) Error() string { return e.Message }

func BadRequest(msg string) error          { return &HTTPError{Status: http.StatusBadRequest, Message: msg} }
func BadRequestf(f string, a ...any) error { return BadRequest(fmt.Sprintf(f, a...)) }
func NotFound(msg string) error            { return &HTTPError{Status: http.StatusNotFound, Message: msg} }
func NotFoundf(f string, a ...any) error   { return NotFound(fmt.Sprintf(f, a...)) }
func Forbidden(msg string) error           { return &HTTPError{Status: http.StatusForbidden, Message: msg} }
func Conflict(msg string) error            { return &HTTPError{Status: http.StatusConflict, Message: msg} }
func Conflictf(f string, a ...any) error   { return Conflict(fmt.Sprintf(f, a...)) }
func BadGateway(msg string) error          { return &HTTPError{Status: http.StatusBadGateway, Message: msg} }
func ServiceUnavailable(msg string) error {
	return &HTTPError{Status: http.StatusServiceUnavailable, Message: msg}
}

// WriteError renders err using Java's PdExceptionMapper JSON envelope.
func WriteError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	msg := ""
	var he *HTTPError
	if errors.As(err, &he) {
		status = he.Status
		msg = he.Message
	} else if err != nil {
		msg = err.Error()
	}
	msg = FormatError(msg, http.StatusText(status))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"message": msg})
}

// WriteJSON writes status and a JSON body with Content-Type: application/json.
func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
