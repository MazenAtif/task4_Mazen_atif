package main

import (
	"bufio"
	"fmt"
	"log"
	"net/rpc"
	"os"
	"strings"
	"sync"
)

type Message struct {
	Sender   string
	Content  string
	ClientID string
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

func main() {
	// Connect to the RPC server
	client, err := rpc.Dial("tcp", "localhost:1234")
	if err != nil {
		log.Fatal("Dialing error:", err)
	}
	defer client.Close()

	reader := bufio.NewReader(os.Stdin)

	// Get user name
	fmt.Print("Enter your name: ")
	name, _ := reader.ReadString('\n')
	name = strings.TrimSpace(name)

	// Register with the server
	var registerReply RegisterReply
	err = client.Call("ChatServer.Register", RegisterRequest{Name: name}, &registerReply)
	if err != nil {
		log.Fatal("Registration error:", err)
	}

	clientID := registerReply.ClientID
	fmt.Printf("Connected as %s (ID: %s)\n", name, clientID)
	fmt.Println("Start chatting! Type 'exit' to quit.")
	fmt.Println()

	// Channel to signal when client is done
	done := make(chan bool)
	var wg sync.WaitGroup

	// Goroutine to receive broadcasts from server
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			// Check if we should stop
			select {
			case <-done:
				return
			default:
			}

			var broadcast string
			err := client.Call("ChatServer.ReceiveBroadcast", clientID, &broadcast)
			if err != nil {
				log.Println("Error receiving broadcast:", err)
				select {
				case done <- true:
				default:
				}
				return
			}
			if broadcast != "" {
				fmt.Printf("\n[Broadcast] %s\n", broadcast)
				fmt.Print("> ")
			}
		}
	}()

	// Main loop to send messages
	for {
		fmt.Print("> ")
		text, _ := reader.ReadString('\n')
		text = strings.TrimSpace(text)

		if text == "exit" {
			// Unregister from server
			var unregisterReply bool
			client.Call("ChatServer.Unregister", clientID, &unregisterReply)
			
			fmt.Println("Goodbye!")
			close(done)
			break
		}

		// Send message to server (will be broadcast to others)
		msg := Message{
			Sender:   name,
			Content:  text,
			ClientID: clientID,
		}
		var reply Reply

		err = client.Call("ChatServer.SendMessage", msg, &reply)
		if err != nil {
			log.Println("Error sending message:", err)
			close(done)
			break
		}
	}

	// Wait for broadcast goroutine to finish
	wg.Wait()
}