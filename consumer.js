/**
 * RFID Event Consumer
 * Permanent running consumer that processes events from RabbitMQ queue
 * and sends them to the remote endpoint
 */

const { config, validateConsumerConfig } = require('./config/config');
const RabbitMQPool = require('./services/rabbitmqPool');
const QueueConsumer = require('./services/queueConsumer');
const TelemetryService = require('./services/telemetryService');

// Validate consumer configuration on startup
try {
    validateConsumerConfig();
} catch (error) {
    console.error('Consumer configuration error:', error.message);
    process.exit(1);
}

// Initialize RabbitMQ connection pool
const rabbitmqPool = new RabbitMQPool(config.rabbitmq);

// Initialize telemetry service
const telemetryService = new TelemetryService(config);

// Set telemetry service on RabbitMQ pool for metrics tracking
rabbitmqPool.setTelemetryService(telemetryService);

// Initialize queue consumer
const queueConsumer = new QueueConsumer(
    rabbitmqPool,
    config.rabbitmq.queueName,
    config.consumer
);

// Set telemetry service on queue consumer for metrics tracking
queueConsumer.setTelemetryService(telemetryService);

/**
 * Graceful shutdown handler
 */
async function shutdown() {
    console.log('\nShutting down RFID event consumer...');
    
    // Stop telemetry service
    telemetryService.stop();
    
    // Send final telemetry before shutdown
    try {
        await telemetryService.sendTelemetry(rabbitmqPool, null, queueConsumer, null);
    } catch (error) {
        console.error('Error sending final telemetry:', error);
    }
    
    try {
        await queueConsumer.stop();
        console.log('Consumer stopped');
    } catch (error) {
        console.error('Error stopping consumer:', error);
    }
    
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

// Handle RabbitMQ connection errors
rabbitmqPool.on('error', (error) => {
    console.error('RabbitMQ pool error:', error);
    // Record error in telemetry
    telemetryService.recordError(error, 'consumer.rabbitmqPool');
});

rabbitmqPool.on('close', () => {
    console.log('RabbitMQ connection closed, attempting to restart consumer...');
    // The pool will attempt to reconnect automatically
    // Once reconnected, we need to restart the consumer
    setTimeout(async () => {
        try {
            if (!queueConsumer.isRunning()) {
                await queueConsumer.start();
            }
        } catch (error) {
            console.error('Failed to restart consumer:', error);
        }
    }, 5000);
});

rabbitmqPool.on('reconnect', async () => {
    console.log('RabbitMQ reconnected, restarting consumer...');
    try {
        if (!queueConsumer.isRunning()) {
            await queueConsumer.start();
        }
    } catch (error) {
        console.error('Failed to restart consumer after reconnect:', error);
    }
});

// Start the consumer
(async () => {
    try {
        console.log('Starting RFID event consumer...');
        console.log(`Queue: ${config.rabbitmq.queueName}`);
        console.log(`Remote endpoint: ${config.consumer.remoteEndpointUrl}`);
        console.log(`Prefetch count: ${config.consumer.prefetchCount}`);
        
        await queueConsumer.start();
        console.log('Consumer is running and waiting for messages...');
        
        // Start telemetry service
        telemetryService.start(rabbitmqPool, null, queueConsumer, null);
    } catch (error) {
        console.error('Failed to start consumer:', error);
        // Record error in telemetry
        telemetryService.recordError(error, 'consumer.start');
        process.exit(1);
    }
})();

