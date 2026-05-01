package producer

import (
	"encoding/json"
	"fmt"
	"log"

	"github.com/IBM/sarama"
)

type Producer struct {
	syncProducer sarama.SyncProducer
	topic        string
}

func NewProducer(brokers []string, topic string) (*Producer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V3_4_0_0

	config.Producer.RequiredAcks = sarama.WaitForAll

	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true

	p, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("gagal buat producer: %w", err)
	}

	log.Println("[Producer] Sarama SyncProducer siap")
	return &Producer{syncProducer: p, topic: topic}, nil
}

func (p *Producer) PublishMessage(event interface{}, key string) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("gagal marshal event: %w", err)
	}

	message := &sarama.ProducerMessage{
		Topic: p.topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(data),
	}

	partition, offset, err := p.syncProducer.SendMessage(message)
	if err != nil {
		return fmt.Errorf("gagal kirim message: %w", err)
	}

	log.Printf("[Producer] Message sent to topic %s, partition %d, offset %d", p.topic, partition, offset)
	return nil
}

func (p *Producer) Close() error {
	return p.syncProducer.Close()
}
