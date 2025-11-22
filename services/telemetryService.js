/**
 * Telemetry Service
 * Collects and sends telemetry data to the remote endpoint
 */

const request = require('request');

class TelemetryService {
    constructor(config) {
        this.config = config;
        this.metrics = {
            // Producer metrics
            producer: {
                eventsPublished: 0,
                eventsPublishedFailed: 0,
                lastPublishedAt: null,
            },
            // Consumer metrics
            consumer: {
                eventsConsumed: 0,
                eventsProcessed: 0,
                eventsProcessedFailed: 0,
                lastConsumedAt: null,
                lastProcessedAt: null,
                isRunning: false,
            },
            // RabbitMQ metrics
            rabbitmq: {
                connected: false,
                reconnectAttempts: 0,
                lastConnectedAt: null,
                lastDisconnectedAt: null,
                channelOpen: false,
            },
            // Request loop metrics
            requestLoops: {
                activeCount: 0,
                refreshCount: 0,
                lastRefreshAt: null,
                endpoints: [],
            },
            // General metrics
            general: {
                uptime: 0,
                startTime: Date.now(),
                errors: [],
                lastErrorAt: null,
                lastTelemetrySentAt: null,
            },
        };
        
        this.intervalId = null;
        this.telemetryInterval = parseInt(process.env.TELEMETRY_INTERVAL || '60000', 10); // Default 60 seconds
    }

    /**
     * Update producer metrics
     */
    updateProducerMetrics(eventsPublished = 0, eventsPublishedFailed = 0) {
        if (eventsPublished > 0) {
            this.metrics.producer.eventsPublished += eventsPublished;
            this.metrics.producer.lastPublishedAt = new Date().toISOString();
        }
        if (eventsPublishedFailed > 0) {
            this.metrics.producer.eventsPublishedFailed += eventsPublishedFailed;
        }
    }

    /**
     * Update consumer metrics
     */
    updateConsumerMetrics(eventsConsumed = 0, eventsProcessed = 0, eventsProcessedFailed = 0, isRunning = null) {
        if (eventsConsumed > 0) {
            this.metrics.consumer.eventsConsumed += eventsConsumed;
            this.metrics.consumer.lastConsumedAt = new Date().toISOString();
        }
        if (eventsProcessed > 0) {
            this.metrics.consumer.eventsProcessed += eventsProcessed;
            this.metrics.consumer.lastProcessedAt = new Date().toISOString();
        }
        if (eventsProcessedFailed > 0) {
            this.metrics.consumer.eventsProcessedFailed += eventsProcessedFailed;
        }
        if (isRunning !== null) {
            this.metrics.consumer.isRunning = isRunning;
        }
    }

    /**
     * Update RabbitMQ metrics
     */
    updateRabbitMQMetrics(connected = null, reconnectAttempts = null, channelOpen = null) {
        if (connected !== null) {
            this.metrics.rabbitmq.connected = connected;
            if (connected) {
                this.metrics.rabbitmq.lastConnectedAt = new Date().toISOString();
            } else {
                this.metrics.rabbitmq.lastDisconnectedAt = new Date().toISOString();
            }
        }
        if (reconnectAttempts !== null) {
            this.metrics.rabbitmq.reconnectAttempts = reconnectAttempts;
        }
        if (channelOpen !== null) {
            this.metrics.rabbitmq.channelOpen = channelOpen;
        }
    }

    /**
     * Update request loop metrics
     */
    updateRequestLoopMetrics(activeCount = null, refreshCount = 0, endpoints = null) {
        if (activeCount !== null) {
            this.metrics.requestLoops.activeCount = activeCount;
        }
        if (refreshCount > 0) {
            this.metrics.requestLoops.refreshCount += refreshCount;
            this.metrics.requestLoops.lastRefreshAt = new Date().toISOString();
        }
        if (endpoints !== null) {
            this.metrics.requestLoops.endpoints = endpoints.map(e => ({
                url: e.url,
                group: e.group || null,
                room: e.room || null,
            }));
        }
    }

    /**
     * Record an error
     */
    recordError(error, context = 'general') {
        const errorInfo = {
            message: error.message || String(error),
            context,
            timestamp: new Date().toISOString(),
            stack: error.stack || null,
        };
        
        // Keep last 10 errors
        this.metrics.general.errors.push(errorInfo);
        if (this.metrics.general.errors.length > 10) {
            this.metrics.general.errors.shift();
        }
        
        this.metrics.general.lastErrorAt = new Date().toISOString();
    }

    /**
     * Collect current metrics from services
     */
    collectMetrics(rabbitmqPool, queueProducer, queueConsumer, loopManager) {
        // Update general metrics
        this.metrics.general.uptime = Math.floor((Date.now() - this.metrics.general.startTime) / 1000);

        // Update RabbitMQ metrics from pool
        if (rabbitmqPool) {
            this.updateRabbitMQMetrics(
                rabbitmqPool.connection !== null,
                rabbitmqPool.reconnectAttempts,
                rabbitmqPool.channel !== null
            );
        }

        // Update consumer metrics
        if (queueConsumer) {
            this.updateConsumerMetrics(
                0, // eventsConsumed - tracked separately via increment calls
                0, // eventsProcessed - tracked separately via increment calls
                0, // eventsProcessedFailed - tracked separately via increment calls
                queueConsumer.isRunning ? queueConsumer.isRunning() : false
            );
        }

        // Update request loop metrics
        if (loopManager) {
            this.updateRequestLoopMetrics(
                loopManager.getActiveLoopCount ? loopManager.getActiveLoopCount() : 0
            );
        }

        return this.metrics;
    }

    /**
     * Send telemetry data to remote endpoint
     */
    async sendTelemetry(rabbitmqPool = null, queueProducer = null, queueConsumer = null, loopManager = null) {
        try {
            // Collect current metrics
            const metrics = this.collectMetrics(rabbitmqPool, queueProducer, queueConsumer, loopManager);

            const telemetryData = {
                type: 'service_telemetry',
                status: this.metrics.rabbitmq.connected ? 'healthy' : 'degraded',
                timestamp: new Date().toISOString(),
                metrics: {
                    producer: {
                        ...metrics.producer,
                    },
                    consumer: {
                        ...metrics.consumer,
                    },
                    rabbitmq: {
                        ...metrics.rabbitmq,
                    },
                    requestLoops: {
                        ...metrics.requestLoops,
                    },
                    general: {
                        uptime: metrics.general.uptime,
                        startTime: new Date(metrics.general.startTime).toISOString(),
                        errorCount: metrics.general.errors.length,
                        lastErrorAt: metrics.general.lastErrorAt,
                        recentErrors: metrics.general.errors.slice(-5), // Last 5 errors
                    },
                },
                service: process.env.SERVICE_NAME || 'field-service',
                version: process.env.SERVICE_VERSION || '1.0.0',
            };

            // Send to telemetry endpoint
            await this._sendToEndpoint(telemetryData);

            // Update last sent time
            this.metrics.general.lastTelemetrySentAt = new Date().toISOString();

            return true;
        } catch (error) {
            console.error('Failed to send telemetry:', error);
            this.recordError(error, 'telemetry');
            return false;
        }
    }

    /**
     * Send telemetry data to remote endpoint
     * @private
     */
    _sendToEndpoint(data) {
        return new Promise((resolve, reject) => {
            // Construct telemetry endpoint URL
            // Remove trailing slash from base URL if present
            const baseUrl = this.config.telemetry.endpoint;
            const url = `${baseUrl}`;
            
            request.post(
                url,
                {
                    json: true,
                    body: data,
                    timeout: 10000,
                    headers: {
                        'event-id': this.config.event.eventId,
                        'field-id': this.config.event.fieldId,
                        'Content-Type': 'application/json',
                    },
                    auth: {
                        user: this.config.remoteEndpoint.user,
                        pass: this.config.remoteEndpoint.password,
                        sendImmediately: false,
                    },
                    strictSSL: false,
                },
                (error, response, body) => {
                    if (error) {
                        reject(new Error(`Failed to send telemetry: ${error.message}`));
                        return;
                    }

                    if (response.statusCode >= 200 && response.statusCode < 300) {
                        resolve(body);
                    } else {
                        reject(new Error(`Failed to send telemetry. Status: ${response.statusCode}, Body: ${JSON.stringify(body)}`));
                    }
                }
            );
        });
    }

    /**
     * Start periodic telemetry sending
     */
    start(rabbitmqPool = null, queueProducer = null, queueConsumer = null, loopManager = null) {
        if (this.intervalId) {
            console.log('Telemetry service already started');
            return;
        }

        console.log(`Starting telemetry service (interval: ${this.telemetryInterval}ms)`);

        // Send initial telemetry
        this.sendTelemetry(rabbitmqPool, queueProducer, queueConsumer, loopManager).catch(err => {
            console.error('Initial telemetry send failed:', err);
        });

        // Set up periodic sending
        this.intervalId = setInterval(() => {
            this.sendTelemetry(rabbitmqPool, queueProducer, queueConsumer, loopManager).catch(err => {
                console.error('Periodic telemetry send failed:', err);
            });
        }, this.telemetryInterval);
    }

    /**
     * Stop periodic telemetry sending
     */
    stop() {
        if (this.intervalId) {
            clearInterval(this.intervalId);
            this.intervalId = null;
            console.log('Telemetry service stopped');
        }
    }

    /**
     * Get current metrics
     */
    getMetrics() {
        return { ...this.metrics };
    }

    /**
     * Reset metrics (useful for testing)
     */
    resetMetrics() {
        this.metrics = {
            producer: {
                eventsPublished: 0,
                eventsPublishedFailed: 0,
                lastPublishedAt: null,
            },
            consumer: {
                eventsConsumed: 0,
                eventsProcessed: 0,
                eventsProcessedFailed: 0,
                lastConsumedAt: null,
                lastProcessedAt: null,
                isRunning: false,
            },
            rabbitmq: {
                connected: false,
                reconnectAttempts: 0,
                lastConnectedAt: null,
                lastDisconnectedAt: null,
                channelOpen: false,
            },
            requestLoops: {
                activeCount: 0,
                refreshCount: 0,
                lastRefreshAt: null,
                endpoints: [],
            },
            general: {
                uptime: 0,
                startTime: Date.now(),
                errors: [],
                lastErrorAt: null,
                lastTelemetrySentAt: null,
            },
        };
    }
}

module.exports = TelemetryService;

