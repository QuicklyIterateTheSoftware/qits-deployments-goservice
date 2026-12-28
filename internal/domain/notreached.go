package domain

import (
	"errors"
	"net/http"
	"net/url"
)

// NotReached marks an error that says only that something could not be asked: it is down, or what leads
// to it is. It is no answer, so what was asked for is neither done nor refused (qits-5570).
func NotReached(err error) error { return notReached{err} }

type notReached struct{ error }

func (n notReached) Unwrap() error { return n.error }

// IsNotReached reports whether err is one of NotReached, or an HTTP call without an answer.
func IsNotReached(err error) bool {
	var marked notReached
	var call *url.Error
	return errors.As(err, &marked) || errors.As(err, &call)
}

// Answered is err for an HTTP answer with that status. The gateway gives these for a service that is down.
func Answered(status int, err error) error {
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return NotReached(err)
	}
	return err
}
