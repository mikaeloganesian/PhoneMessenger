package main

import (
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
)

// SafeConn хранит соединение и его мьютекс для безопасной записи
type SafeConn struct {
	conn *websocket.Conn
	mu   sync.Mutex
}

type ConnectionManager struct {
	roomConnections map[string][]*SafeConn
	mu              sync.Mutex // Глобальный мьютекс для карты roomConnections
}

func NewConnectionManager() *ConnectionManager {
	return &ConnectionManager{
		roomConnections: make(map[string][]*SafeConn),
	}
}

func (cm *ConnectionManager) connect(conn *websocket.Conn, roomID string) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	safeConn := &SafeConn{conn: conn}
	cm.roomConnections[roomID] = append(cm.roomConnections[roomID], safeConn)
	log.Printf("Клиент подключился к комнате %s. Всего в комнате: %d", roomID, len(cm.roomConnections[roomID]))
}

func (cm *ConnectionManager) disconnect(conn *websocket.Conn, roomID string) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if connections, ok := cm.roomConnections[roomID]; ok {
		for i, c := range connections {
			if c.conn == conn {
				cm.roomConnections[roomID] = append(connections[:i], connections[i+1:]...)
				log.Printf("Клиент отключился от комнаты %s. Осталось в комнате: %d", roomID, len(cm.roomConnections[roomID]))
				break
			}
		}

		if len(cm.roomConnections[roomID]) == 0 {
			delete(cm.roomConnections, roomID)
		}
	}
}

func (cm *ConnectionManager) broadcastJSON(message map[string]interface{}, sender *websocket.Conn, roomID string) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if connections, ok := cm.roomConnections[roomID]; ok {
		for _, safeConn := range connections {
			if safeConn.conn != sender {
				go func(sc *SafeConn, msg map[string]interface{}) {
					sc.mu.Lock()
					defer sc.mu.Unlock()

					err := sc.conn.WriteJSON(msg)
					if err != nil {
						log.Printf("Ошибка при отправке JSON клиенту: %v", err)
						sc.conn.Close()
					}
				}(safeConn, message)
			}
		}
	}
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func main() {
	manager := NewConnectionManager()

	router := mux.NewRouter()

	router.HandleFunc("/ws/{room_id}", func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		roomID := vars["room_id"]

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Println("Ошибка при обновлении HTTP-соединения:", err)
			return
		}

		manager.connect(conn, roomID)
		defer func() {
			manager.disconnect(conn, roomID)
			conn.Close()
		}()

		for {
			var msg map[string]interface{}
			err := conn.ReadJSON(&msg)
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					log.Printf("Неожиданное закрытие соединения: %v", err)
				}
				break
			}
			manager.broadcastJSON(msg, conn, roomID)
		}
	})

	log.Println("WebSocket сервер запущен на :8080")
	if err := http.ListenAndServe(":8080", router); err != nil {
		log.Fatal("ListenAndServe:", err)
	}
}
