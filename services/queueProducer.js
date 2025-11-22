/**
 * Queue Producer Service
 * Publishes RFID events to RabbitMQ queue
 */

class QueueProducer {
    constructor(rabbitmqPool, queueName) {
        this.pool = rabbitmqPool;
        this.queueName = queueName;
        this.initialized = false;
        this.telemetryService = null; // Will be set externally
    }

    /**
     * Set telemetry service for metrics tracking
     */
    setTelemetryService(telemetryService) {
        this.telemetryService = telemetryService;
    }

    /**
     * Initialize the queue (ensure it exists)
     */
    async initialize() {
        if (this.initialized) {
            return;
        }

        try {
            await this.pool.assertQueue(this.queueName, {
                durable: true,
            });
            this.initialized = true;
            console.log(`Queue "${this.queueName}" initialized`);
        } catch (error) {
            console.error(`Failed to initialize queue "${this.queueName}":`, error);
            throw error;
        }
    }

    /**
     * Publish an event to the queue
     * @param {string} sourceUrl - The source URL where the event originated
     * @param {Object} event - The event data to publish
     * @returns {Promise<boolean>} True if message was sent successfully
     */
    async publishEvent(sourceUrl, event) {
        if (!this.initialized) {
            await this.initialize();
        }

        try {
            const channel = await this.pool.getChannel();
            const message = {
                sourceUrl,
                rfid: event.data.CardNo,
                timestamp: event.data.UTC,
            };

            const sent = channel.sendToQueue(
                this.queueName,
                Buffer.from(JSON.stringify(message)),
                {
                    persistent: true, // Message survives broker restart
                }
            );

            if (sent) {
                console.log(`Event published to queue "${this.queueName}" from ${sourceUrl}`);
                // Update telemetry metrics
                if (this.telemetryService) {
                    this.telemetryService.updateProducerMetrics(1, 0);
                }
                return true;
            } else {
                console.warn(`Failed to publish event to queue "${this.queueName}" - channel buffer full`);
                // Update telemetry metrics
                if (this.telemetryService) {
                    this.telemetryService.updateProducerMetrics(0, 1);
                }
                return false;
            }
        } catch (error) {
            console.error(`Error publishing event to queue "${this.queueName}":`, error);
            // Update telemetry metrics
            if (this.telemetryService) {
                this.telemetryService.updateProducerMetrics(0, 1);
                this.telemetryService.recordError(error, 'queueProducer');
            }
            throw error;
        }
    }
}

module.exports = QueueProducer;

