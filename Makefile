.PHONY: help build run test tidy vet clean docker-up docker-down

BINARY_NAME := bin/user-event-service
CMD_PATH    := .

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