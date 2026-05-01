package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"user-event-service/handler"
)

func main() {
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	http.HandleFunc("GET /register", handler.RegisterHandler)

	srv := &http.Server{Addr: ":8080"}

	go func() {
		log.Println("Server jalan di :8080")
		srv.ListenAndServe()
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("Shutting down...")
	cancel()
	srv.Shutdown(context.Background())
}
