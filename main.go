package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"user-event-service/consumer"
	"user-event-service/handler"
	"user-event-service/model"
	"user-event-service/producer"
)

const (
	KafkaBrokers = "localhost:9092"
	KafkaTopic   = "user-registered"
)

func main() {
	p, err := producer.NewProducer([]string{KafkaBrokers}, KafkaTopic)
	if err != nil {
		log.Fatal(err)
	}
	defer p.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go consumer.Run(
		ctx, []string{KafkaBrokers}, KafkaTopic,
		"email-service",
		func(u model.UserEvent) {
			log.Printf("[email-service] Kirim welcome email ke %s", u.Email)
		},
	)

	go consumer.Run(
		ctx, []string{KafkaBrokers}, KafkaTopic,
		"analytics-service",
		func(u model.UserEvent) {
			log.Printf("[analytics-service] Catat user baru id=%s", u.ID)
		},
	)

	registerHandler := handler.NewRegisterHandler(p)

	http.HandleFunc("POST /register", registerHandler.RegisterHandler)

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
