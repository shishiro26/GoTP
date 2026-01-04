package main

import (
	"log"
	"net"
	"time"
)

const (
	workerCount = 5 
	queueSize   = 100 
)

func handleConnection(conn net.Conn) {
	defer conn.Close()

	err := conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if err != nil {
		log.Printf("Failed to set read deadline: %v", err)
		return
	}

	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		log.Printf("Error reading from connection: %v", err)
		return
	}

	request := string(buf[:n])
	log.Printf("Received request: %s", request)

	time.Sleep(1 * time.Second)

	response := "HTTP/1.1 200 OK\r\nContent-Length: 15\r\nContent-Type: text/plain\r\n\r\nHello world!!!\r\n"
	_, err = conn.Write([]byte(response))
	if err != nil {
		log.Printf("Error writing response: %v", err)
		return
	}

	log.Printf("Response sent to %s", conn.RemoteAddr())
}

func Worker(id int, jobs <-chan net.Conn) {
	for conn := range jobs {
		log.Printf("Worker %d handling connection from %s", id, conn.RemoteAddr())
		handleConnection(conn)
	}
}

func main() {
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatalf("Error starting TCP server: %v", err)
	}
	defer listener.Close()

	log.Println("TCP server listening on :8080")

	jobs := make(chan net.Conn, queueSize)

	for i := 1; i <= workerCount; i++ {
		go Worker(i, jobs)
	}

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Error accepting connection: %v", err)
			continue
		}

		log.Printf("Client connected: %s", conn.RemoteAddr())

		select {
		case jobs <- conn:
		default:
			log.Printf("Job queue full, rejecting connection from %s", conn.RemoteAddr())
			conn.Close()
		}
	}
}
