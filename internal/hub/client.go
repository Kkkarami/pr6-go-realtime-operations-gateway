package hub

import (
	"log"
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait      = 10 * time.Second
	maxMessageSize = 512
)

func NewClient(h *Hub, conn *websocket.Conn) *Client {
	return &Client{
		hub:  h,
		conn: conn,
		send: make(chan []byte, 256),
	}
}

func (c *Client) ReadPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadLimit(maxMessageSize)

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			log.Printf("[WS] Помилка читання: %v", err)
			break
		}

		c.hub.broadcast <- message
	}
}

func (c *Client) WritePump() {
	defer c.conn.Close()

	for {
		message, ok := <-c.send

		c.conn.SetWriteDeadline(time.Now().Add(writeWait))

		if !ok {
			c.conn.WriteMessage(websocket.CloseMessage, []byte{})
			return
		}

		if err := c.conn.WriteMessage(websocket.TextMessage, message); err != nil {
			log.Printf("[WS] Помилка надсилання: %v", err)
			return
		}
	}
}