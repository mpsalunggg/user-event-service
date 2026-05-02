# User Event Service

Overview of the registration flow: the API persists the user, publishes a **`user-registered`** event to Kafka, and independent consumers react without blocking the HTTP response.

```mermaid
flowchart LR
  subgraph ClientBlock[" "]
    C["client<br/>curl / app"]
  end

  subgraph APIStack["API handler"]
    direction TB
    H["POST /register :8080<br/><small>producer</small>"]
    DB[("database<br/>users table")]
    H -->|"simpan"| DB
  end

  subgraph KafkaBroker["Kafka broker"]
    classDef kafkaTopic fill:#faf5ff,stroke:#7c3aed,stroke-width:2px
    subgraph Topic["topic: user-registered"]
      direction LR
      P0["partition 0<br/><small>off:0 usr-xxx</small>"]
      P1["partition 1<br/><small>(kosong)</small>"]
      P2["partition 2<br/><small>(kosong)</small>"]
      class Topic,P0,P1,P2 kafkaTopic
    end
  end

  Email["email-service<br/><small>kirim welcome email</small>"]
  Analytics["analytics-service<br/><small>catat user baru</small>"]

  C -->|"POST"| H
  H -.->|"201 Created"| C
  H -->|"publish"| Topic
  Topic --> Email
  Topic --> Analytics
```

## Kafka CLI (`kafkacli`)

A Go binary at `cmd/kafkacli` that connects directly to the Kafka broker from the host — no `docker exec` required.

**Prerequisite:** broker must be running (`docker compose up -d`).

| Sub-command | What it does |
|-------------|--------------|
| `consume`   | Read messages from a topic and print to stdout |
| `produce`   | Send messages to a topic (one-liner or interactive stdin) |
| `topics`    | List all topics with their metadata |

### Usage via `go run`

```bash
# Consume — only new messages
go run ./cmd/kafkacli consume

# Consume — all retained messages from offset 0
go run ./cmd/kafkacli consume -from-beginning

# Consume different topic/broker
go run ./cmd/kafkacli consume -topic my-topic -broker localhost:9092

# Produce — single message
go run ./cmd/kafkacli produce -msg '{"name":"Budi","email":"budi@example.com"}'

# Produce — interactive (type one message per line, Ctrl-C to exit)
go run ./cmd/kafkacli produce

# List topics
go run ./cmd/kafkacli topics
```

### Usage via `make`

```bash
make kafkacli-consume                          # new messages only
make kafkacli-consume ARGS="-from-beginning"   # from offset 0
make kafkacli-produce ARGS='-msg {"name":"x"}' # single message
make kafkacli-produce                          # interactive stdin
make kafkacli-topics                           # list topics

# Build binary to bin/kafkacli
make build-kafkacli
./bin/kafkacli consume -from-beginning
```