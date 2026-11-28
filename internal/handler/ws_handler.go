package handler

import (
	"log"
	"net/http"

	"pr6-go-realtime-operations-gateway/internal/hub"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type WSHandler struct {
	hub *hub.Hub
}

func NewWSHandler(h *hub.Hub) *WSHandler {
	return &WSHandler{hub: h}
}

func (h *WSHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[WS] Помилка оновлення з'єднання: %v", err)
		return
	}

	client := hub.NewClient(h.hub, conn)

	h.hub.Register(client)

	go client.WritePump()
	client.ReadPump()
}
