package gateway

import (
	"net/http"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	clientID := r.RemoteAddr + r.URL.String()
	ch := s.bus.Subscribe(clientID)
	defer s.bus.Unsubscribe(clientID)

	dagFilter := r.URL.Query().Get("dag_id")

	for evt := range ch {
		// Filter by dag_id if specified
		if dagFilter != "" {
			if dagID, ok := evt.Extra["dag_id"].(string); ok && dagID != dagFilter {
				continue
			}
		}
		if err := conn.WriteJSON(evt); err != nil {
			return
		}
	}
}
