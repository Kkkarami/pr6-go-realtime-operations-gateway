package main

import (
	"log"
	"net/http"

	"pr6-go-realtime-operations-gateway/internal/handler"
	"pr6-go-realtime-operations-gateway/internal/hub"
)

func main() {
	webSocketHub := hub.NewHub()

	go webSocketHub.Run()

	mux := http.NewServeMux()

	mux.HandleFunc("/api/v1/metrics/stream", handler.SSEHandler)
	mux.Handle("/api/v1/ws", handler.NewWSHandler(webSocketHub))

	log.Println("[SERVER] Сервер запущено на порту :8080")
	log.Println("[SSE] Endpoint: http://localhost:8080/api/v1/metrics/stream")
	log.Println("[WS] Endpoint: ws://localhost:8080/api/v1/ws")

	if err := http.ListenAndServe(":8080", mux); err != nil {
		log.Fatal("[SERVER] Помилка запуску:", err)
	}
}
