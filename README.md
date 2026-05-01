# User Event Service

Overview of the registration flow: the API persists the user, publishes a **`user-registered`** event to Kafka, and independent consumers react without blocking the HTTP response.

```mermaid
flowchart TB
  subgraph ClientBlock[" "]
    direction TB
    C["client<br/>curl / app"]
  end
  subgraph APIBlock["API handler"]
    direction TB
    H["POST /register :8080<br/><small>producer</small>"]
  end
  DB[("database<br/>users table")]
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
  H -->|"simpan"| DB
  H -->|"publish"| Topic
  Topic --> Email
  Topic --> Analytics
```