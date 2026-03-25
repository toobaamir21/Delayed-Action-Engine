# Delayed Action Engine

A distributed task scheduling system built with Node.js, RabbitMQ, and Redis. This project demonstrates a scalable architecture for enqueueing, scheduling, and executing delayed jobs.

## 🏗️ Architecture

The system consists of three main microservices:

```
┌─────────────────────────────────────────────────────────────┐
│                       Client Application                     │
└────────────────────────┬────────────────────────────────────┘
                         │ HTTP POST /enqueue
                         ▼
┌─────────────────────────────────────────────────────────────┐
│                    API Service (Port 3000)                   │
│                   Express.js + RabbitMQ                      │
│  - Enqueues new jobs to schedule_queue                       │
│  - Provides job status tracking                              │
└────────────────────────┬────────────────────────────────────┘
                         │ schedule_queue
                         ▼
┌─────────────────────────────────────────────────────────────┐
│               Scheduler Service (No Public Port)             │
│           RabbitMQ Consumer + Redis Storage                  │
│  - Consumes jobs from schedule_queue                         │
│  - Stores jobs in Redis sorted set (indexed by runAt time)   │
│  - Polls Redis every 1s for ready jobs                       │
│  - Sends ready jobs to execute_queue                         │
└────────────────────────┬────────────────────────────────────┘
                         │ execute_queue
                         ▼
┌─────────────────────────────────────────────────────────────┐
│                  Worker Service (No Public Port)             │
│                    RabbitMQ Consumer                         │
│  - Consumes jobs from execute_queue                          │
│  - Executes jobs based on job type                           │
│  - Logs execution results                                    │
└─────────────────────────────────────────────────────────────┘
```

## 📋 Project Structure

```
delayed-action-engine/
├── api/                    # API Service
│   ├── Dockerfile
│   ├── package.json
│   └── index.js           # Express server
├── scheduler/             # Scheduler Service
│   ├── Dockerfile
│   ├── package.json
│   └── schedular.js       # Job scheduling logic
├── worker/                # Worker Service
│   ├── Dockerfile
│   ├── package.json
│   └── worker.js          # Job execution logic
├── docker-compose.yml     # Infrastructure orchestration
└── README.md             # This file
```

## 🚀 Getting Started

### Prerequisites

- [Docker](https://www.docker.com/products/docker-desktop) (v20.10+)
- [Docker Compose](https://docs.docker.com/compose/install/) (v1.29+)

### Installation & Running

1. **Navigate to the project directory:**
   ```bash
   cd delayed-action-engine
   ```

2. **Start all services using Docker Compose:**
   ```bash
   docker-compose up --build
   ```

   This will start:
   - **API**: http://localhost:3000
   - **RabbitMQ Management UI**: http://localhost:15672 (guest/guest)
   - **Redis**: localhost:6379
   - **Scheduler**: Running in background
   - **Worker**: Running in background

3. **Verify services are healthy:**
   ```bash
   curl http://localhost:3000/health
   ```

   Expected response:
   ```json
   {
     "status": "OK",
     "timestamp": "2026-03-25T10:30:00.000Z",
     "uptime": 5.234,
     "connectedToRabbitMQ": true
   }
   ```

## 📡 API Endpoints

### POST /enqueue
Enqueue a new delayed job for execution.

**Request:**
```bash
curl -X POST http://localhost:3000/enqueue \
  -H "Content-Type: application/json" \
  -d '{
    "data": "Hello, World!",
    "delay": 10000,
    "type": "print"
  }'
```

**Parameters:**
- `data` (required): The payload to be processed by the job
- `delay` (optional, ms): Milliseconds until execution (default: 10000ms)
- `type` (optional): Job type for handler selection (default: "print")

**Response (202 Accepted):**
```json
{
  "status": "queued",
  "jobId": "1711356600000abc123",
  "scheduledFor": "2026-03-25T10:30:10.000Z",
  "message": "Job has been queued for execution"
}
```

**Error Response (400 Bad Request):**
```json
{
  "error": "Missing 'data' in request body"
}
```

### GET /job/:jobId
Check the status of a queued job.

**Request:**
```bash
curl http://localhost:3000/job/1711356600000abc123
```

**Response (200 OK):**
```json
{
  "jobId": "1711356600000abc123",
  "status": "queued",
  "createdAt": 1711356600000,
  "scheduledFor": 1711356610000,
  "type": "print"
}
```

**Error Response (404 Not Found):**
```json
{
  "error": "Job not found"
}
```

### GET /health
Check the health status of the API service.

**Request:**
```bash
curl http://localhost:3000/health
```

**Response (200 OK):**
```json
{
  "status": "OK",
  "timestamp": "2026-03-25T10:30:00.000Z",
  "uptime": 123.456,
  "connectedToRabbitMQ": true
}
```

## 🔧 Services Overview

### API Service
- **Port**: 3000
- **Language**: Node.js (Express)
- **Responsibilities**:
  - Accept job enqueue requests from clients
  - Validate request data
  - Generate unique job IDs
  - Push jobs to RabbitMQ schedule_queue
  - Track job status locally
  - Provide health check endpoint

### Scheduler Service
- **Port**: None (internal)
- **Language**: Node.js
- **Dependencies**: RabbitMQ, Redis
- **Responsibilities**:
  - Consume jobs from schedule_queue
  - Store jobs in Redis sorted set (indexed by execution time)
  - Poll Redis every 1 second for jobs ready to execute
  - Move ready jobs to execute_queue
  - Handle errors gracefully with proper logging

### Worker Service
- **Port**: None (internal)
- **Language**: Node.js
- **Dependencies**: RabbitMQ
- **Responsibilities**:
  - Consume jobs from execute_queue
  - Execute jobs based on type
  - Handle job type routing via job handlers
  - Acknowledge successful jobs
  - Requeue failed jobs for retry

## 📝 Job Format

Jobs flow through the system in the following JSON format:

```json
{
  "id": "1711356600000abc123",
  "runAt": 1711356610000,
  "type": "print",
  "payload": "Hello, World!",
  "createdAt": 1711356600000
}
```

- **id**: Unique identifier for the job
- **runAt**: Unix timestamp for when the job should execute
- **type**: Handler type for job execution (extensible)
- **payload**: Data to be processed
- **createdAt**: Job creation timestamp

## 🔄 Job Lifecycle

1. **Enqueueing**: Client sends POST request to `/enqueue`
2. **Scheduling**: API creates job with `runAt` timestamp and sends to schedule_queue
3. **Storing**: Scheduler consumes job and stores in Redis sorted set
4. **Polling**: Scheduler polls Redis every second for ready jobs
5. **Releasing**: When `runAt` time is reached, job moves to execute_queue
6. **Execution**: Worker consumes job and executes based on job type
7. **Completion**: Worker acknowledges job after successful execution

## 🐳 Docker Compose Services

The `docker-compose.yml` orchestrates 5 services:

| Service | Image | Port | Purpose |
|---------|-------|------|---------|
| api | Custom (node:18-alpine) | 3000 | API Server |
| scheduler | Custom (node:18-alpine) | N/A | Job Scheduler |
| worker | Custom (node:18-alpine) | N/A | Job Worker |
| redis | redis:7 | 6379 | Job Storage |
| rabbitmq | rabbitmq:3-management | 5672, 15672 | Message Queue |

All services include health checks and automatic restart policies.

## 📊 Environment Variables

Configure services via environment variables in `docker-compose.yml`:

```yaml
environment:
  REDIS_HOST: redis          # Redis hostname
  RABBITMQ_URL: amqp://rabbitmq  # RabbitMQ connection URL
```

## 🛡️ Error Handling

### API Errors
- **400**: Missing required request fields
- **404**: Job ID not found in status tracking
- **500**: RabbitMQ connection failure or other server errors

### Scheduler Errors
- Logs job scheduling failures with error context
- Continues polling even if individual job scheduling fails
- Gracefully handles Redis connection issues with retry logic

### Worker Errors
- Failed jobs are negatively acknowledged (nack) with requeue flag
- Failed jobs return to the queue for retry
- Execution errors are logged with job ID context

## 🔌 Extending Job Handlers

To add custom job types, modify the `jobHandlers` object in `worker.js`:

```javascript
const jobHandlers = {
  print: async (payload) => {
    console.log("[JOB_HANDLER] Print job:", payload);
  },
  email: async (payload) => {
    // Send email logic
    console.log("[JOB_HANDLER] Sending email to:", payload.to);
  },
  webhook: async (payload) => {
    // Call webhook logic
    console.log("[JOB_HANDLER] Calling webhook:", payload.url);
  },
  default: async (payload) => {
    console.log("[JOB_HANDLER] Executing job with payload:", payload);
  }
};
```

Then enqueue jobs with the custom type:

```bash
curl -X POST http://localhost:3000/enqueue \
  -H "Content-Type: application/json" \
  -d '{
    "data": { "to": "user@example.com", "subject": "Test" },
    "type": "email"
  }'
```

## 📈 Scaling Considerations

- **Multiple Workers**: Run multiple worker instances to increase throughput
- **Redis Clustering**: Use Redis Cluster for high availability
- **RabbitMQ Clustering**: Use RabbitMQ Cluster for message queue redundancy
- **API Load Balancing**: Use a load balancer (nginx, HAProxy) in front of API instances
- **Job Status Database**: Replace in-memory Map with Redis/PostgreSQL for distributed deployments

## 🧹 Shutdown

Services handle graceful shutdown:

```bash
# Ctrl+C or send SIGINT signal
# Services will:
# 1. Stop accepting new jobs/connections
# 2. Complete in-flight operations
# 3. Close database connections
# 4. Exit cleanly
```

## 📚 Development

### Local Development (Without Docker)

1. **Install dependencies for each service:**
   ```bash
   cd api && npm install
   cd ../scheduler && npm install
   cd ../worker && npm install
   ```

2. **Start Redis and RabbitMQ locally:**
   ```bash
   # Using Docker (without full compose)
   docker run -d -p 6379:6379 redis:7
   docker run -d -p 5672:5672 -p 15672:15672 rabbitmq:3-management
   ```

3. **Start each service in separate terminals:**
   ```bash
   # Terminal 1: API
   cd api && npm start

   # Terminal 2: Scheduler
   cd scheduler && npm start

   # Terminal 3: Worker
   cd worker && npm start
   ```

### Logging

All services use structured logging with prefixes:
- `[COMPONENT]`: Service name
- `[STATUS]`: Operation status (SUCCESS, ERROR, RETRY, etc.)
- Timestamps and detailed error messages for debugging

## 🤝 Contributing

- Follow existing code structure and naming conventions
- Add comprehensive logging for debugging
- Handle errors gracefully with proper cleanup
- Update this README with any architectural changes

## 📄 License

ISC

## 📞 Support

For issues or questions, refer to the Docker logs:

```bash
docker-compose logs -f api
docker-compose logs -f scheduler
docker-compose logs -f worker
```

---

**Last Updated**: March 25, 2026
