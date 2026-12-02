// test-endpoint is an isolated integration fixture, not part of the service API.
package main

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"slices"
	"sync"
	"time"
)

func main() {
	var mu sync.Mutex
	state := struct {
		Status  int `json:"status"`
		DelayMS int `json:"delay_ms"`
	}{Status: 204}
	var requests [][]byte
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("PUT /control", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		next := state
		mu.Unlock()
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&next); err != nil || next.Status < 200 || next.Status > 599 || next.DelayMS < 0 || next.DelayMS > 30000 {
			http.Error(w, "invalid control", 400)
			return
		}
		mu.Lock()
		state = next
		mu.Unlock()
		w.WriteHeader(204)
	})
	mux.HandleFunc("GET /requests", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		// Bodies are immutable; copy the list before doing network I/O.
		snapshot := slices.Clone(requests)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snapshot)
	})
	mux.HandleFunc("POST /webhook", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
		if err != nil {
			w.WriteHeader(413)
			return
		}
		mu.Lock()
		current := state
		if len(requests) == 32 {
			requests = requests[1:]
		}
		requests = append(requests, body)
		mu.Unlock()
		timer := time.NewTimer(time.Duration(current.DelayMS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
		}
		w.WriteHeader(current.Status)
	})
	log.Fatal((&http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}).ListenAndServe())
}
