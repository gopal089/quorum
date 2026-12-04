package server

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/gopal089/quorum/kv"
)

// Handler returns the HTTP API:
//
//	PUT    /kv/{key}   store the request body as the value  -> 204
//	GET    /kv/{key}   return the value                     -> 200, or 404
//	DELETE /kv/{key}   remove the key (missing keys too)    -> 204
//	GET    /healthz    liveness check                       -> 200 "ok"
//
// Keys may contain slashes (/kv/users/42 has key "users/42") and are
// URL-decoded. Errors are plain text: 400 for a bad key, 413 for a value over
// kv.MaxValueSize, 500 if the write could not be made durable and 503 after
// Close.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /kv/{key...}", s.handlePut)
	mux.HandleFunc("GET /kv/{key...}", s.handleGet)
	mux.HandleFunc("DELETE /kv/{key...}", s.handleDelete)
	mux.HandleFunc("GET /healthz", handleHealth)
	return mux
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, kv.MaxValueSize))
	if err != nil {
		if tooBig := (*http.MaxBytesError)(nil); errors.As(err, &tooBig) {
			http.Error(w, fmt.Sprintf("value is larger than %d bytes", kv.MaxValueSize),
				http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "reading request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.Put(r.PathValue("key"), value); err != nil {
		s.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	value, found, err := s.Get(r.PathValue("key"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	if !found {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	h := w.Header()
	// Values are arbitrary bytes. Never let a browser guess they are HTML.
	h.Set("Content-Type", "application/octet-stream")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Length", strconv.Itoa(len(value)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(value) // a failed write means the client went away
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if err := s.Delete(r.PathValue("key")); err != nil {
		s.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.WriteString(w, "ok\n")
}

// writeError maps an error from Put, Get or Delete to an HTTP response.
func (s *Server) writeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, kv.ErrInvalidCommand):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case errors.Is(err, ErrClosed):
		http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
	default:
		// Storage failures and anything unexpected. The details are in the
		// server log; don't leak file paths to clients.
		http.Error(w, "storage failure: the write was not saved", http.StatusInternalServerError)
	}
}
