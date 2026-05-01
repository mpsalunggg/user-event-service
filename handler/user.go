package handler

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"
	"user-event-service/model"
	"user-event-service/producer"
)

type RegisterHandler struct {
	p *producer.Producer
}

func NewRegisterHandler(p *producer.Producer) *RegisterHandler {
	return &RegisterHandler{p: p}
}

func (h *RegisterHandler) RegisterHandler(w http.ResponseWriter, r *http.Request) {
	var user model.UserEvent
	if err := json.NewDecoder(r.Body).Decode(&user); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	user.ID = fmt.Sprintf("usr-%d", time.Now().UnixMilli())
	user.CreatedAt = time.Now()

	log.Printf("[API] User %s disimpan ke DB", user.Email)

	// Publish event to Kafka — key = user.ID
	if err := h.p.PublishMessage(user, user.ID); err != nil {
		log.Printf("[API] Gagal publish: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	// Balas client - don't wait for consumer to finish
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(map[string]string{
		"id":      user.ID,
		"message": "registered",
	})

}
