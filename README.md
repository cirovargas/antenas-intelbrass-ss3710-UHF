Integração com antena Intelbras SS 3710 UHF

Recebe os eventos, repassa pra uma api remota via rabbitmq


# RFID Presence Service

A Node.js service that monitors multiple RFID endpoints by establishing continuous HTTP connections and processing multipart/x-mixed-replace streams.

## Project Structure

```
services/field/
├── app.js                    # Main entry point (producer)
├── consumer.js               # Consumer entry point
├── config/
│   └── config.js           # Configuration management and validation
├── services/
│   ├── endpointFetcher.js  # Fetches endpoint list from remote API
│   ├── requestLoopManager.js # Manages continuous request loops
│   ├── bufferProcessor.js   # Processes multipart stream buffers
│   ├── eventParser.js       # Parses RFID event data
│   ├── rabbitmqPool.js      # RabbitMQ connection pool
│   ├── queueProducer.js     # Publishes events to RabbitMQ queue
│   └── queueConsumer.js     # Consumes events from queue and sends to API
├── package.json
└── README.md
```

## Modules

### `config/config.js`
- Loads environment variables using `dotenv`
- Validates required configuration
- Exports centralized configuration object

### `services/endpointFetcher.js`
- Fetches the list of endpoints from the remote API
- Handles authentication and error cases
- Supports optional group filtering

### `services/requestLoopManager.js`
- Manages multiple concurrent request loops
- Handles connection lifecycle (start, stop, restart)
- Automatically restarts failed connections
- Extracts boundary from response headers

### `services/bufferProcessor.js`
- Processes multipart/x-mixed-replace stream buffers
- Extracts complete parts using boundary markers
- Handles incomplete chunks correctly

### `services/eventParser.js`
- Parses key-value formatted event strings
- Handles JSON data within events
- Provides callback mechanism for event handling

### `app.js`
- Main entry point (producer)
- Orchestrates all services
- Publishes events to RabbitMQ queue
- Handles graceful shutdown
- Sets up periodic endpoint refresh

### `consumer.js`
- Consumer entry point
- Runs permanently to process queued events
- Sends events to remote API endpoint
- Handles reconnection and error recovery

### `services/rabbitmqPool.js`
- Manages RabbitMQ connection pool
- Handles automatic reconnection
- Provides connection and channel management

### `services/queueProducer.js`
- Publishes RFID events to RabbitMQ queue
- Ensures queue exists before publishing
- Handles publishing errors gracefully

### `services/queueConsumer.js`
- Consumes events from RabbitMQ queue
- Sends events to remote API endpoint
- Implements message acknowledgment
- Handles failed messages with requeue

## Configuration

Required environment variables (in `.env` file):

### Producer Configuration (app.js)

```env
REMOTE_ENDPOINT_URL=https://api.example.com/endpoints
REMOTE_ENDPOINT_USER=username
REMOTE_ENDPOINT_PASSWORD=password
EVENT_ID=123
FIELD_ID=456
GROUP=optional-group-name
REFRESH_INTERVAL=30000
BOUNDARY=--myboundary
```

### RabbitMQ Configuration

```env
RABBITMQ_HOST=localhost
RABBITMQ_PORT=5672
RABBITMQ_USERNAME=guest
RABBITMQ_PASSWORD=guest
RABBITMQ_VHOST=/
RABBITMQ_QUEUE_NAME=rfid_events
RABBITMQ_MAX_RECONNECT_ATTEMPTS=10
RABBITMQ_RECONNECT_DELAY=5000
```

### Consumer Configuration (consumer.js)

```env
CONSUMER_REMOTE_ENDPOINT_URL=https://api.example.com/api/field/rfid-events
CONSUMER_REMOTE_ENDPOINT_USER=username
CONSUMER_REMOTE_ENDPOINT_PASSWORD=password
CONSUMER_PREFETCH_COUNT=10
EVENT_ID=123
FIELD_ID=456
```

Note: If `CONSUMER_REMOTE_ENDPOINT_URL` is not set, it will fall back to `REMOTE_ENDPOINT_URL`.

## Installation

```bash
npm install
```

## Usage

### Running the Producer

The producer monitors RFID endpoints and publishes events to the queue:

```bash
node app.js
```

### Running the Consumer

The consumer processes events from the queue and sends them to the remote API:

```bash
node consumer.js
```

### Running Both Services

For production, you should run both services. They can run on the same machine or different machines:

```bash
# Terminal 1 - Producer
node app.js

# Terminal 2 - Consumer
node consumer.js
```

Or use process managers like PM2:

```bash
pm2 start app.js --name rfid-producer
pm2 start consumer.js --name rfid-consumer
```

## Features

- **Modular Architecture**: Easy to maintain and test individual components
- **RabbitMQ Integration**: Reliable message queue for event processing
- **Connection Pooling**: Efficient RabbitMQ connection management with auto-reconnect
- **Message Persistence**: Events survive broker restarts (durable queues)
- **Error Handling**: Automatic retry and recovery for failed connections
- **Dynamic Endpoint Management**: Automatically adds/removes endpoints based on remote API
- **Graceful Shutdown**: Properly cleans up connections on SIGINT/SIGTERM
- **Configurable**: All settings via environment variables
- **Scalable**: Multiple consumers can process events in parallel

## Extending the Service

### Custom Event Handler

Modify `app.js` to add custom event handling:

```javascript
const loopManager = new RequestLoopManager({
    defaultBoundary: config.boundary,
    onEvent: (url, event) => {
        // Your custom logic here
        // e.g., send to API, queue, database, etc.
    },
});
```

### Filtering Events

Modify `services/eventParser.js` to filter specific event types:

```javascript
if (event.Code !== 'AccessControl') {
    return;
}
```

## Architecture

The service is split into two main components:

1. **Producer (app.js)**: 
   - Monitors RFID endpoints
   - Parses events from multipart streams
   - Publishes events to RabbitMQ queue
   - Decoupled from API sending logic

2. **Consumer (consumer.js)**:
   - Consumes events from RabbitMQ queue
   - Sends events to remote API endpoint
   - Handles retries and error recovery
   - Can be scaled horizontally (multiple consumers)

This architecture provides:
- **Reliability**: Events are queued and won't be lost if API is temporarily unavailable
- **Scalability**: Multiple consumers can process events in parallel
- **Decoupling**: Producer and consumer can be deployed independently
- **Resilience**: Failed API calls don't affect event collection

