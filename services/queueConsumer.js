/**
 * Queue Consumer Service
 * Consumes events from RabbitMQ queue and sends them to remote endpoint
 */

const request = require('request');

class QueueConsumer {
    constructor(rabbitmqPool, queueName, config) {
        this.pool = rabbitmqPool;
        this.queueName = queueName;
        this.config = config;
        this.consuming = false;
        this.channel = null;
        this.consumerTag = null;
        this.telemetryService = null; // Will be set externally
    }

    /**
     * Set telemetry service for metrics tracking
     */
    setTelemetryService(telemetryService) {
        this.telemetryService = telemetryService;
    }

    /**
     * Start consuming messages from the queue
     */
    async start() {
        if (this.consuming) {
            console.log('Consumer is already running');
            return;
        }

        try {
            // Ensure queue exists
            await this.pool.assertQueue(this.queueName, {
                durable: true,
            });

            this.channel = await this.pool.getChannel();
            
            // Set prefetch to limit unacknowledged messages
            await this.channel.prefetch(this.config.prefetchCount || 10);

            console.log(`Starting consumer for queue "${this.queueName}"...`);

            // Start consuming
            const result = await this.channel.consume(
                this.queueName,
                async (msg) => {
                    if (msg === null) {
                        return;
                    }

                    // Update telemetry metrics - event consumed
                    if (this.telemetryService) {
                        this.telemetryService.updateConsumerMetrics(1, 0, 0);
                    }

                    try {
                        await this.processMessage(msg);
                    } catch (error) {
                        console.error('Error processing message:', error);
                        // Update telemetry metrics - processing failed
                        if (this.telemetryService) {
                            this.telemetryService.updateConsumerMetrics(0, 0, 1);
                            this.telemetryService.recordError(error, 'queueConsumer');
                        }
                        // Reject and requeue the message
                        this.channel.nack(msg, false, true);
                    }
                },
                {
                    noAck: false, // Manual acknowledgment
                }
            );

            this.consumerTag = result.consumerTag;
            this.consuming = true;
            console.log(`Consumer started with tag: ${this.consumerTag}`);
            // Update telemetry metrics - consumer running
            if (this.telemetryService) {
                this.telemetryService.updateConsumerMetrics(0, 0, 0, true);
            }
        } catch (error) {
            console.error('Failed to start consumer:', error);
            throw error;
        }
    }

    /**
     * Process a single message from the queue
     * @private
     */
    async processMessage(msg) {
        try {
            const content = JSON.parse(msg.content.toString());
            const { sourceUrl, rfid, timestamp } = content;

            console.log(`Processing event from ${sourceUrl} (received at ${timestamp})`);

            // Send event to remote endpoint
            const success = await this.sendToRemoteEndpoint(rfid, sourceUrl, timestamp);

            if (success) {
                // Acknowledge the message
                this.channel.ack(msg);
                console.log(`Event successfully sent to remote endpoint and acknowledged`);
                // Update telemetry metrics - event processed successfully
                if (this.telemetryService) {
                    this.telemetryService.updateConsumerMetrics(0, 1, 0);
                }
            } else {
                // Reject and requeue the message
                this.channel.nack(msg, false, true);
                console.log(`Failed to send event to remote endpoint, message requeued`);
                // Update telemetry metrics - event processed failed
                if (this.telemetryService) {
                    this.telemetryService.updateConsumerMetrics(0, 0, 1);
                }
            }
        } catch (error) {
            console.error('Error processing message:', error);
            // Reject and requeue on error
            this.channel.nack(msg, false, true);
            throw error;
        }
    }

    /**
     * Send event to remote endpoint
     * @private
     */
    async sendToRemoteEndpoint(rfid, sourceUrl, timestamp) {
        return new Promise((resolve) => {
            const payload = {
                rfid,
                sourceUrl,
                timestamp,
            };

            request.post(
                this.config.remoteEndpointRfidUrl,
                {
                    json: true,
                    body: payload,
                    timeout: 10000,
                    headers: {
                        'event-id': this.config.eventId,
                        'field-id': this.config.fieldId,
                        'Content-Type': 'application/json',
                    },
                    auth: {
                        user: this.config.remoteEndpointUser,
                        pass: this.config.remoteEndpointPassword,
                        sendImmediately: false,
                    },
                    strictSSL: false,
                },
                (error, response, body) => {
                    if (error) {
                        console.error('Error sending event to remote endpoint:', error.message);
                        resolve(false);
                        return;
                    }

                    if (response.statusCode >= 200 && response.statusCode < 300) {
                        console.log(`Event sent successfully. Status: ${response.statusCode}`);
                        resolve(true);
                    } else {
                        console.error(
                            `Failed to send event. Status: ${response.statusCode}`,
                            body
                        );
                        resolve(false);
                    }
                }
            );
        });
    }

    /**
     * Stop consuming messages
     */
    async stop() {
        if (!this.consuming) {
            return;
        }

        try {
            if (this.channel && this.consumerTag) {
                await this.channel.cancel(this.consumerTag);
                console.log(`Consumer stopped (tag: ${this.consumerTag})`);
            }
            this.consuming = false;
            this.consumerTag = null;
            // Update telemetry metrics - consumer stopped
            if (this.telemetryService) {
                this.telemetryService.updateConsumerMetrics(0, 0, 0, false);
            }
        } catch (error) {
            console.error('Error stopping consumer:', error);
            throw error;
        }
    }

    /**
     * Check if consumer is running
     */
    isRunning() {
        return this.consuming;
    }
}

module.exports = QueueConsumer;

