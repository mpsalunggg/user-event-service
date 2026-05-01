package consumer

import (
	"context"
	"encoding/json"
	"log"

	"github.com/IBM/sarama"
)

type Handler[T interface{}] struct {
	GroupID string
	Process func(message T)
}

func (h *Handler[T]) Setup(sarama.ConsumerGroupSession) error {
	log.Printf("[%s] Session dimulai", h.GroupID)
	return nil
}

func (h *Handler[T]) Cleanup(sarama.ConsumerGroupSession) error {
	log.Printf("[%s] Session selesai", h.GroupID)
	return nil
}

func (h *Handler[T]) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		var payload T

		if err := json.Unmarshal(message.Value, &payload); err != nil {
			log.Printf("[%s] Parse error offset=%d: %v", h.GroupID, message.Offset, err)
			// keep mark to avoid stuck at this offset
			session.MarkMessage(message, "")
			continue
		}

		log.Printf("[%s] Terima partition=%d offset=%d",
			h.GroupID, message.Partition, message.Offset)

		// run business logic
		h.Process(payload)

		// MarkMessage = mark offset as processed
		// Sarama auto-commit periodically after this
		session.MarkMessage(message, "")
	}
	return nil
}

func Run[T interface{}](
	ctx context.Context,
	brokers []string,
	topic string,
	groupID string,
	process func(message T),
) {
	config := sarama.NewConfig()
	config.Version = sarama.V3_4_0_0
	config.Consumer.Offsets.Initial = sarama.OffsetNewest

	// Auto-commit offsets periodically
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = 1

	group, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		log.Fatalf("[%s] Gagal buat consumer group: %v", groupID, err)
	}
	defer group.Close()

	handler := &Handler[T]{GroupID: groupID, Process: process}
	log.Printf("[%s] Consumer siap, topic=%s", groupID, topic)

	for {
		// Consume blocking - restart automatically after rebalance
		if err := group.Consume(ctx, []string{topic}, handler); err != nil {
			log.Printf("[%s] Consume error: %v", groupID, err)
		}
		if ctx.Err() != nil {
			return // context cancel = shutdown
		}
	}
}
