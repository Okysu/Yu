package yu

import (
	"errors"
	"fmt"
	"log"
	"net/http"
)

// HTTPError lets a skill fail a request with a specific HTTP status code.
//
// The wrapped error is logged server-side; the client receives only the status
// text. Status codes outside 400-599 fall back to 500. Return it as the last
// (error) return value of a skill:
//
//	func validate(req yu.Request) (Input, error) {
//		if req.QueryDefault("token", "") == "" {
//			return Input{}, &yu.HTTPError{Status: 401, Err: errMissingToken}
//		}
//		...
//	}
//
// HTTPError only maps the status. It does not prevent sibling skills in the
// same wave from running; use a typed dependency if ordering matters.
type HTTPError struct {
	Status int
	Err    error
}

// Error implements error.
func (e *HTTPError) Error() string {
	text := http.StatusText(e.Status)
	if text == "" {
		text = "unknown status"
	}
	if e.Err == nil {
		return fmt.Sprintf("http %d %s", e.Status, text)
	}
	return fmt.Sprintf("http %d %s: %v", e.Status, text, e.Err)
}

// Unwrap exposes the wrapped error to errors.Is/As.
func (e *HTTPError) Unwrap() error {
	return e.Err
}

// ErrorHandler formats framework errors. The status is chosen by Yu and the
// cause may contain sensitive details. Install a handler through Config.
type ErrorHandler func(r *http.Request, status int, cause error) Response

// JSONErrorHandler returns a stable JSON body without exposing the cause.
func JSONErrorHandler(_ *http.Request, status int, _ error) Response {
	return JSON(status, struct {
		Status int    `json:"status"`
		Error  string `json:"error"`
	}{status, http.StatusText(status)})
}

func errorStatus(err error) int {
	var he *HTTPError
	switch {
	case errors.Is(err, ErrRouteTimeout):
		return http.StatusGatewayTimeout
	case errors.Is(err, ErrSchedulerClosed), errors.Is(err, ErrQueueFull):
		return http.StatusServiceUnavailable
	case errors.As(err, &he) && he != nil && he.Status >= 400 && he.Status <= 599:
		return he.Status
	default:
		return http.StatusInternalServerError
	}
}

func (engine *Engine) writeError(w http.ResponseWriter, r *http.Request, status int, cause error, plain string) {
	if handler := engine.config.ErrorHandler; handler != nil {
		resp := handler(r, status, cause)
		resp.Status = status
		writeResponse(w, resp)
		return
	}
	http.Error(w, plain, status)
}

func (engine *Engine) writeExecutionError(w http.ResponseWriter, req *http.Request, route string, err error) int {
	status := errorStatus(err)
	plain := http.StatusText(status)
	switch {
	case errors.Is(err, ErrRouteTimeout):
		plain = "504 Gateway Timeout: " + ErrRouteTimeout.Error()
	case errors.Is(err, ErrSchedulerClosed), errors.Is(err, ErrQueueFull):
		plain = "503 Service Unavailable"
	default:
		log.Printf("[Yu Error] %s: %v", route, err)
		if status == http.StatusInternalServerError {
			plain = "500 Internal Server Error"
		}
	}
	engine.writeError(w, req, status, err, plain)
	return status
}

func writeResponse(w http.ResponseWriter, resp Response) {
	for k, v := range resp.Header {
		w.Header().Set(k, v)
	}
	for k, values := range resp.MultiHeader {
		for _, value := range values {
			w.Header().Add(k, value)
		}
	}
	if resp.Status == 0 {
		resp.Status = http.StatusOK
	}
	w.WriteHeader(resp.Status)
	_, _ = w.Write(resp.Body)
}
