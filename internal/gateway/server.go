package gateway

import (
	"context"
	"log"
	"net/http"

	"github.com/coder/websocket"
)

type Gateway struct {
	clients map[*websocket.Conn]bool
}

func NewGateway() *Gateway {
	return &Gateway{
		clients: make(map[*websocket.Conn]bool),
	}
}

func (g *Gateway) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns: []string{"*"},
	})
	if err != nil {
		log.Printf("Failed to accept connection: %v", err)
		return
	}
	defer conn.Close(websocket.StatusNormalClosure, "")

	g.clients[conn] = true
	defer delete(g.clients, conn)

	ctx := context.Background()
	for {
		messageType, p, err := conn.Read(ctx)
		if err != nil {
			log.Printf("Read error: %v", err)
			break
		}
		log.Printf("Received: %s", p)
		err = conn.Write(ctx, messageType, p)
		if err != nil {
			log.Printf("Write error: %v", err)
			break
		}
	}
}

func (g *Gateway) Broadcast(message []byte) {
	ctx := context.Background()
	for client := range g.clients {
		err := client.Write(ctx, websocket.MessageText, message)
		if err != nil {
			log.Printf("Broadcast error: %v", err)
			client.Close(websocket.StatusInternalError, "write failed")
			delete(g.clients, client)
		}
	}
}
