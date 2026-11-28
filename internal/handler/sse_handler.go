package handler

import (
	"encoding/json"
	"log"
	"net/http"
	"runtime"
	"time"
)

type Metrics struct {
	Time      string `json:"time"`
	Goroutines int    `json:"goroutines"`
	AllocMB   uint64 `json:"alloc_mb"`
}

func SSEHandler(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming не підтримується", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	log.Printf("[SSE] Клієнт підключився: %s", r.RemoteAddr)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			log.Printf("[SSE] Клієнт відключився: %s", r.RemoteAddr)
			return

		case <-ticker.C:
			var memory runtime.MemStats
			runtime.ReadMemStats(&memory)

			metrics := Metrics{
				Time:       time.Now().Format(time.RFC3339),
				Goroutines: runtime.NumGoroutine(),
				AllocMB:    memory.Alloc / 1024 / 1024,
			}

			data, err := json.Marshal(metrics)
			if err != nil {
				log.Printf("[SSE] Помилка JSON: %v", err)
				continue
			}

			if _, err := w.Write([]byte("data: " + string(data) + "\n\n")); err != nil {
				log.Printf("[SSE] Помилка надсилання: %v", err)
				return
			}

			flusher.Flush()
		}
	}
}