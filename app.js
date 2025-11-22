/**
 * RFID Presence Service
 * Main entry point for the RFID presence monitoring service
 * 
 * This service continuously monitors multiple RFID endpoints by:
 * 1. Fetching a list of endpoints from a remote API
 * 2. Establishing continuous HTTP connections to each endpoint
 * 3. Processing multipart/x-mixed-replace streams
 * 4. Parsing and handling RFID events
 * 5. Publishing events to RabbitMQ queue
 */

const { config, validateConfig } = require('./config/config');
const { fetchEndpointList } = require('./services/endpointFetcher');
const RequestLoopManager = require('./services/requestLoopManager');
const RabbitMQPool = require('./services/rabbitmqPool');
const QueueProducer = require('./services/queueProducer');
const TelemetryService = require('./services/telemetryService');

// Validate configuration on startup
try {
    validateConfig();
} catch (error) {
    console.error('Configuration error:', error.message);
    process.exit(1);
}

// Initialize RabbitMQ connection pool
const rabbitmqPool = new RabbitMQPool(config.rabbitmq);

// Initialize queue producer
const queueProducer = new QueueProducer(rabbitmqPool, config.rabbitmq.queueName);

// Initialize telemetry service
const telemetryService = new TelemetryService(config);

// Set telemetry service on all services for metrics tracking
rabbitmqPool.setTelemetryService(telemetryService);
queueProducer.setTelemetryService(telemetryService);

// Initialize the request loop manager
const loopManager = new RequestLoopManager({
    defaultBoundary: config.boundary,
    onEvent: async (url, event) => {
        console.log(`Evento recebido de ${url}:`, event);
        try {
            // Publish event to RabbitMQ queue
            if (event.Code === 'AccessControl') {
                await queueProducer.publishEvent(url, event);
            }
        } catch (error) {
            console.error('Failed to publish event to queue:', error.message);
            // Record error in telemetry
            telemetryService.recordError(error, 'app.onEvent');
            // Log the event even if queue publish fails
            console.log(`Evento recebido de ${url}:`, event);
        }
    },
});

// Set telemetry service on loop manager
loopManager.setTelemetryService(telemetryService);

/**
 * Main refresh function - fetches endpoint list and updates request loops
 */
async function refreshEndpoints() {
    try {
        const endpoints = await fetchEndpointList(config);
        console.log(`Fetched ${endpoints.length} endpoint(s)`);
        loopManager.updateRequestLoops(endpoints);
    } catch (error) {
        console.error('Failed to refresh endpoints:', error.message);
        // Record error in telemetry
        telemetryService.recordError(error, 'refreshEndpoints');
    }
}

/**
 * Graceful shutdown handler
 */
async function shutdown() {
    console.log('\nShutting down RFID presence service...');
    
    // Stop telemetry service
    telemetryService.stop();
    
    // Send final telemetry before shutdown
    try {
        await telemetryService.sendTelemetry(rabbitmqPool, queueProducer, null, loopManager);
    } catch (error) {
        console.error('Error sending final telemetry:', error);
    }
    
    loopManager.stopAll();
    
    try {
        await rabbitmqPool.close();
        console.log('RabbitMQ connection closed');
    } catch (error) {
        console.error('Error closing RabbitMQ connection:', error);
    }
    
    process.exit(0);
}

// Register shutdown handlers
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

// Start the service
console.log('Starting RFID presence service...');
console.log(`Remote endpoint: ${config.remoteEndpoint.url}`);
console.log(`Group filter: ${config.group || 'none (all endpoints)'}`);
console.log(`Refresh interval: ${config.refreshInterval}ms`);
console.log(`Default boundary: ${config.boundary}`);

// Initial fetch
refreshEndpoints();

// Set up periodic refresh
setInterval(refreshEndpoints, config.refreshInterval);

// Start telemetry service
telemetryService.start(rabbitmqPool, queueProducer, null, loopManager);
