package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"
)

const (
	defaultBroker = "localhost:9092"
	defaultTopic  = "user-registered"
	defaultGroup  = "kafkacli-debug"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: kafkacli <command> [flags]")
		fmt.Println("Commands: consume, produce, topics")
		os.Exit(1)
	}

	switch os.Args[1] {
	case "consume":
		runConsume(os.Args[2:])
	case "produce":
		runProduce(os.Args[2:])
	case "topics":
		runTopics(os.Args[2:])
	default:
		fmt.Printf("Unknown command: %s\n", os.Args[1])
		os.Exit(1)
	}
}

func runConsume(args []string) {
	fs := flag.NewFlagSet("consume", flag.ExitOnError)
	broker := fs.String("broker", defaultBroker, "Kafka broker address")
	topic := fs.String("topic", defaultTopic, "Topic to consume")
	group := fs.String("group", defaultGroup, "Consumer group ID")
	fromBeginning := fs.Bool("from-beginning", false, "Read from earliest offset")
	fs.Parse(args)

	cfg := sarama.NewConfig()
	cfg.Version = sarama.V3_4_0_0
	if *fromBeginning {
		cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	} else {
		cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	}

	client, err := sarama.NewConsumerGroup([]string{*broker}, *group, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	handler := &printHandler{}
	log.Printf("Consuming topic=%s group=%s broker=%s", *topic, *group, *broker)

	for {
		if err := client.Consume(ctx, []string{*topic}, handler); err != nil {
			log.Printf("Consume error: %v", err)
		}
		if ctx.Err() != nil {
			return
		}
	}
}

type printHandler struct{}

func (h *printHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *printHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }
func (h *printHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		fmt.Printf("[partition=%d offset=%d] %s\n", msg.Partition, msg.Offset, string(msg.Value))
		sess.MarkMessage(msg, "")
	}
	return nil
}

func runProduce(args []string) {
	fs := flag.NewFlagSet("produce", flag.ExitOnError)
	broker := fs.String("broker", defaultBroker, "Kafka broker address")
	topic := fs.String("topic", defaultTopic, "Topic to produce to")
	msg := fs.String("msg", "", "Single message to send (JSON string). If empty, read from stdin.")
	fs.Parse(args)

	cfg := sarama.NewConfig()
	cfg.Version = sarama.V3_4_0_0
	cfg.Producer.Return.Successes = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll

	p, err := sarama.NewSyncProducer([]string{*broker}, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer p.Close()

	send := func(line string) {
		pm := &sarama.ProducerMessage{
			Topic: *topic,
			Value: sarama.StringEncoder(line),
		}
		partition, offset, err := p.SendMessage(pm)
		if err != nil {
			log.Printf("Error: %v", err)
			return
		}
		fmt.Printf("Sent → partition=%d offset=%d\n", partition, offset)
	}

	if *msg != "" {
		send(*msg)
		return
	}

	// Interactive: one line = one message
	fmt.Println("Type a message per line. Ctrl-C to exit.")
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		send(scanner.Text())
	}
}

func runTopics(args []string) {
	fs := flag.NewFlagSet("topics", flag.ExitOnError)
	broker := fs.String("broker", defaultBroker, "Kafka broker address")
	fs.Parse(args)

	cfg := sarama.NewConfig()
	cfg.Version = sarama.V3_4_0_0

	admin, err := sarama.NewClusterAdmin([]string{*broker}, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer admin.Close()

	topics, err := admin.ListTopics()
	if err != nil {
		log.Fatal(err)
	}

	for name, detail := range topics {
		b, _ := json.MarshalIndent(detail, "  ", "  ")
		fmt.Printf("Topic: %s\n  %s\n", name, string(b))
	}
}
