package main

import (
	"fmt"
	"log"
	"net"
	"net/rpc"
	"sync"
	"time"
)

type ClientInfo struct {
	ID      string
	Name    string
	Channel chan string
}

type ChatServer struct {
	Clients  map[string]*ClientInfo // maps client ID to client info
	mu       sync.Mutex             // protects Clients map
	Messages []string               // stores the chat history
	nextID   int                    // for generating unique client IDs
}

type Message struct {
	Sender   string
	Content  string
	ClientID string // ID of the client sending the message
}

type Reply struct {
	History []string
}

type RegisterRequest struct {
	Name string
}

type RegisterReply struct {
	ClientID string
}

// Register adds a new client and returns their unique ID
func (cs *ChatServer) Register(req RegisterRequest, reply *RegisterReply) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	// Generate unique client ID
	cs.nextID++
	clientID := fmt.Sprintf("client_%d", cs.nextID)

	// Create client info with a buffered channel
	clientInfo := &ClientInfo{
		ID:      clientID,
		Name:    req.Name,
		Channel: make(chan string, 100), // buffered channel for broadcasts
	}

	// Add client to map
	if cs.Clients == nil {
		cs.Clients = make(map[string]*ClientInfo)
	}
	cs.Clients[clientID] = clientInfo

	reply.ClientID = clientID

	// Broadcast join notification to all other clients
	joinMsg := fmt.Sprintf("User %s joined", req.Name)
	go cs.broadcast(joinMsg, clientID)

	log.Printf("Client %s (%s) registered", clientID, req.Name)
	return nil
}

// Unregister removes a client when they disconnect
func (cs *ChatServer) Unregister(clientID string, reply *bool) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	if client, exists := cs.Clients[clientID]; exists {
		close(client.Channel)
		delete(cs.Clients, clientID)
		leaveMsg := fmt.Sprintf("User %s left", client.Name)
		go cs.broadcast(leaveMsg, clientID)
		log.Printf("Client %s unregistered", clientID)
	}

	*reply = true
	return nil
}

// SendMessage broadcasts a message to all clients except the sender
func (cs *ChatServer) SendMessage(msg Message, reply *Reply) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	// Format the message
	formatted := fmt.Sprintf("%s: %s", msg.Sender, msg.Content)
	cs.Messages = append(cs.Messages, formatted)

	// Broadcast to all clients except sender (no self-echo)
	go cs.broadcast(formatted, msg.ClientID)

	// Return empty reply (we don't need history anymore)
	reply.History = []string{}
	return nil
}

// ReceiveBroadcast blocks until a message is available for the client
func (cs *ChatServer) ReceiveBroadcast(clientID string, reply *string) error {
	cs.mu.Lock()
	client, exists := cs.Clients[clientID]
	cs.mu.Unlock()

	if !exists {
		return fmt.Errorf("client %s not found", clientID)
	}

	// Block until a message is received or timeout
	select {
	case msg := <-client.Channel:
		*reply = msg
		return nil
	case <-time.After(30 * time.Second):
		// Timeout to allow periodic checks for client disconnection
		*reply = ""
		return nil
	}
}

// broadcast sends a message to all clients except the sender
func (cs *ChatServer) broadcast(message string, excludeClientID string) {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	for id, client := range cs.Clients {
		if id != excludeClientID {
			select {
			case client.Channel <- message:
				// Message sent successfully
			default:
				// Channel is full, skip this client
				log.Printf("Warning: channel full for client %s, message dropped", id)
			}
		}
	}
}

func main() {
	chatServer := &ChatServer{
		Clients:  make(map[string]*ClientInfo),
		Messages: []string{},
		nextID:   0,
	}

	// Register the ChatServer allows the servers methods to be called by clients
	err := rpc.Register(chatServer)
	if err != nil {
		log.Fatal("Error registering ChatServer:", err)
	}

	// Start listening for TCP connections on port 1234
	listener, err := net.Listen("tcp", ":1234")
	if err != nil {
		log.Fatal("Listener error:", err)
	}
	defer listener.Close()

	fmt.Println("Server running on port 1234...")
	fmt.Println("Waiting for clients to connect...")

	// Accept client connections forever
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Println("Connection error:", err)
			continue
		}
		// (go) handles each client in a separate goroutine to ensure multiclients
		go rpc.ServeConn(conn)
	}
}
