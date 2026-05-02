.PHONY: help build run test tidy vet clean docker-up docker-down build-kafkacli kafkacli-consume kafkacli-produce kafkacli-topics

BINARY_NAME     := bin/user-event-service
CMD_PATH        := .
KAFKACLI_BINARY := bin/kafkacli
KAFKACLI_PATH   := ./cmd/kafkacli

build:
	mkdir -p bin
	go build -o $(BINARY_NAME) $(CMD_PATH)

run:
	go run $(CMD_PATH)

tidy:
	go mod tidy

docker-up:
	docker compose up -d
	
docker-down:
	docker compose down

build-kafkacli:
	mkdir -p bin
	go build -o $(KAFKACLI_BINARY) $(KAFKACLI_PATH)

kafkacli-consume:
	go run $(KAFKACLI_PATH) consume $(ARGS)

kafkacli-produce:
	go run $(KAFKACLI_PATH) produce $(ARGS)

kafkacli-topics:
	go run $(KAFKACLI_PATH) topics $(ARGS)