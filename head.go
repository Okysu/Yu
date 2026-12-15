package yu

import (
	"net/http"
	"strconv"
)

// headWriter counts the representation without buffering it. Delaying the
// final status lets raw handlers write in chunks and still report a length.
type headWriter struct {
	http.ResponseWriter
	status  int
	size    int64
	flushed bool
}

func (w *headWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *headWriter) WriteHeader(code int) {
	if w.status != 0 {
		return
	}
	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	w.status = code
}

func (w *headWriter) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if !w.flushed && w.size == 0 && len(body) != 0 {
		h := w.Header()
		if _, set := h["Content-Type"]; !set && h.Get("Content-Encoding") == "" {
			h.Set("Content-Type", http.DetectContentType(body))
		}
	}
	w.size += int64(len(body))
	return len(body), nil
}

// An explicit flush commits the current headers. A streaming handler may
// still write more chunks, so the final length cannot be inferred here.
func (w *headWriter) FlushError() error {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if !w.flushed {
		w.ResponseWriter.WriteHeader(w.status)
		w.flushed = true
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *headWriter) Flush() { _ = w.FlushError() }

func (w *headWriter) finish() {
	if w.flushed || w.status == 0 {
		return
	}
	h := w.Header()
	if w.size > 0 && w.status >= 200 && w.status != http.StatusNoContent && w.status != http.StatusNotModified &&
		h.Get("Content-Length") == "" && h.Get("Transfer-Encoding") == "" {
		h.Set("Content-Length", strconv.FormatInt(w.size, 10))
	}
	w.ResponseWriter.WriteHeader(w.status)
}
