# 🚀 Reliable Event Dispatcher

A **NestJS monorepo** demonstrating fault-tolerant event-driven architecture using **NATS JetStream**. This project showcases automatic retries, manual acknowledgments, exponential backoff, and Dead Letter Queue (DLQ) patterns.

## 🎯 Overview

This project implements a reliable message processing system with:

- **Gateway (Producer)**: REST API that receives HTTP requests and publishes events to JetStream
- **Worker (Consumer)**: Processes events with controlled chaos (50% failure rate) to demonstrate retry mechanisms

### Key Features

| Feature | Description |
|---------|-------------|
| **Manual ACK/NAK** | Messages are only acknowledged after successful processing |
| **Automatic Retries** | Failed messages are automatically redelivered by NATS |
| **Exponential Backoff** | Retry delays increase: 2s → 4s → 8s → 16s |
| **Dead Letter Queue** | Messages that fail 5 times are moved to a DLQ |
| **Durable Consumers** | Consumer state survives service restarts |

## 🏗️ Architecture

```
┌─────────────────┐         ┌─────────────────┐         ┌─────────────────┐
│                 │         │                 │         │                 │
│  HTTP Client    │───────▶│    Gateway      │───────▶│  NATS JetStream │
│                 │  POST   │   (Producer)    │ publish │    (Stream)     │
│                 │ /events │                 │         │                 │
└─────────────────┘         └─────────────────┘         └────────┬────────┘
                                                                  │
                                                                  │ deliver
                                                                  ▼
                                                        ┌─────────────────┐
                                                        │                 │
                                                        │     Worker      │
                                                        │   (Consumer)    │
                                                        │                 │
                                                        │  ┌───────────┐  │
                                                        │  │ 50% Chaos │  │
                                                        │  └───────────┘  │
                                                        │        │        │
                                                        │   ┌────┴────┐   │
                                                        │   ▼         ▼   │
                                                        │  ACK       NAK  │
                                                        │   │    (retry)  │
                                                        └───┼─────────────┘
                                                            │
                                                            ▼
                                                   After 5 failures
                                                            │
                                                            ▼
                                                    ┌───────────────┐
                                                    │  Dead Letter  │
                                                    │    Queue      │
                                                    │ (DLQ Alerts)  │
                                                    └───────────────┘
```

## 📁 Project Structure

```
reliable_event_dispatcher/
├── apps/
│   ├── gateway/                 # Producer service
│   │   └── src/
│   │       ├── main.ts
│   │       ├── gateway.module.ts
│   │       ├── gateway.controller.ts   # REST endpoints
│   │       └── jetstream.service.ts    # JetStream producer logic
│   └── worker/                  # Consumer service
│       └── src/
│           ├── main.ts
│           ├── worker.module.ts
│           └── consumer.service.ts     # Message processing + DLQ
├── docker-compose.yml           # Production containers
├── docker-compose.dev.yml       # Development with hot-reload
├── Dockerfile.gateway
├── Dockerfile.worker
├── rspack.config.js             # Bundle configuration
├── turbo.json                   # Turborepo config
└── package.json
```

## 🛠️ Tech Stack

- **Runtime**: Node.js 24+
- **Framework**: NestJS 11
- **Message Broker**: NATS JetStream
- **Bundler**: Rspack
- **Monorepo**: Turborepo + pnpm workspaces
- **Linter/Formatter**: Biome

## 🚀 Getting Started

### Prerequisites

- Node.js >= 24
- pnpm >= 10
- Docker & Docker Compose

### Option 1: Local Development (Recommended)

1. **Clone and install dependencies**
   ```bash
   git clone <repository-url>
   cd reliable_event_dispatcher
   pnpm install
   ```

2. **Start NATS JetStream**
   ```bash
   pnpm nats
   ```

3. **Run in development mode**
   ```bash
   pnpm dev
   ```

   This starts both Gateway (port 3000) and Worker (port 3001) with hot-reload.

### Option 2: Docker Compose (Production-like)

```bash
pnpm docker:up
```

This builds optimized containers and runs the full stack.


## 📡 API Endpoints

### Gateway Service (Port 3000)

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET`  | `/` | Hello message |
| `GET`  | `/health` | Health check |
| `POST` | `/events` | Publish an event |

### Example: Publish an Event

```bash
curl -X POST http://localhost:3000/events \
  -H "Content-Type: application/json" \
  -d '{"action": "user.created", "userId": 123}'
```

**Response:**
```json
{
  "success": true,
  "sequence": 1,
  "subject": "events.process"
}
```

## 🎲 How the Chaos Works

The Worker intentionally fails **50% of the time** to demonstrate fault tolerance:

```typescript
// In consumer.service.ts
private async processWithChaos(data, seq): Promise<void> {
  await this.delay(500);
  
  // 🎲 50% chance of failure
  if (Math.random() < 0.5) {
    throw new Error('CHAOS: Random failure occurred!');
  }
  
  // Process successfully...
}
```

### Retry Flow

1. **Message received** → Worker attempts to process
2. **Success (50%)** → `msg.ack()` → Message removed from stream
3. **Failure (50%)** → `msg.nak(delay)` → Scheduled for retry
4. **Retries 1-4** → Exponential backoff (2s, 4s, 8s, 16s)
5. **5th failure** → Moved to Dead Letter Queue

### Example Logs

```
📥 Received message | seq: 1 | attempt: 1/5
❌ Message 1 failed (attempt 1/5): CHAOS: Random failure occurred!
🔄 Will retry in 2000ms

📥 Received message | seq: 1 | attempt: 2/5
❌ Message 1 failed (attempt 2/5): CHAOS: Random failure occurred!
🔄 Will retry in 4000ms

📥 Received message | seq: 1 | attempt: 3/5
🔧 Processing event 1: {"action":"user.created","userId":123}
✅ Message 1 processed successfully
```

### DLQ Alert Example

```
════════════════════════════════════════════════════════════
🚨 CRITICAL ALERT: DEAD MESSAGE
📦 Data: {
  "originalData": {"action":"user.created","userId":123},
  "error": "CHAOS: Random failure occurred!",
  "attempts": 5,
  "failedAt": "2025-12-14T04:30:00.000Z"
}
════════════════════════════════════════════════════════════
```

## 🔧 Configuration

### JetStream Stream Configuration

| Setting | Value | Description |
|---------|-------|-------------|
| Stream Name | `EVENTS` | Name of the message stream |
| Subjects | `events.process`, `events.failed` | Main subject + DLQ |
| Retention | `Workqueue` | Messages deleted after ACK |

### Consumer Configuration

| Setting | Value | Description |
|---------|-------|-------------|
| Consumer Name | `worker-consumer` | Durable consumer identifier |
| ACK Policy | `Explicit` | Manual acknowledgment required |
| ACK Wait | `30s` | Time before redelivery if no ACK |
| Max Deliver | `5` | Maximum delivery attempts |

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `NATS_URL` | `nats://localhost:4222` | NATS server URL |
| `PORT` | `3000` (gateway), `3001` (worker) | HTTP port |

## 📜 Available Scripts

| Script | Description |
|--------|-------------|
| `pnpm dev` | Start both services in dev mode with hot-reload |
| `pnpm build` | Build both services for production |
| `pnpm start` | Run production builds |
| `pnpm nats` | Start NATS JetStream in Docker |
| `pnpm docker:up` | Run full stack in Docker (production) |
| `pnpm docker:down` | Stop and remove Docker containers |
| `pnpm check` | Run Biome linter and formatter |
| `pnpm test` | Run unit tests |

## 🧠 Why This Architecture?

### Why NATS JetStream over basic NATS?

- **Persistence**: Messages survive broker restarts
- **Acknowledgments**: Manual ACK/NAK for reliable processing
- **Replay**: Can replay messages from any point
- **Consumer Groups**: Multiple workers can share the load

### Why Native NATS Client over NestJS Transporter?

The default `@nestjs/microservices` NATS transporter abstracts too much:
- No access to `msg.ack()` / `msg.nak()`
- No JetStream-specific features
- Limited retry control

Using the native `nats` package gives full control over:
- Stream and Consumer configuration
- Manual acknowledgment timing
- Custom retry delays with exponential backoff
- Dead Letter Queue implementation

## 🎓 Learning Outcomes

This project demonstrates:

1. **Event-Driven Architecture**: Decoupled services communicating via messages
2. **Eventual Consistency**: Handling failures gracefully with retries
3. **Resilient Systems**: Automatic recovery from transient failures
4. **Observability**: Clear logging of message flow and failures
5. **Production Patterns**: DLQ, exponential backoff, durable consumers

## 📚 Resources

- [NATS JetStream Documentation](https://docs.nats.io/jetstream)
- [NestJS Microservices](https://docs.nestjs.com/microservices/basics)
- [NATS Node.js Client](https://github.com/nats-io/nats.js)

## 📄 License

MIT
