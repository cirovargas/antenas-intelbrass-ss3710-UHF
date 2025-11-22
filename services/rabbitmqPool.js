/**
 * RabbitMQ Connection Pool
 * Manages a pool of RabbitMQ connections for better performance and reliability
 */

const amqp = require('amqplib');

class RabbitMQPool {
    constructor(config) {
        this.config = config;
        this.connection = null;
        this.channel = null;
        this.reconnectAttempts = 0;
        this.maxReconnectAttempts = config.maxReconnectAttempts || 10;
        this.reconnectDelay = config.reconnectDelay || 5000;
        this.isConnecting = false;
        this.listeners = {
            error: [],
            close: [],
            reconnect: [],
        };
        this.telemetryService = null; // Will be set externally
    }

    /**
     * Set telemetry service for metrics tracking
     */
    setTelemetryService(telemetryService) {
        this.telemetryService = telemetryService;
    }

    /**
     * Get or create a connection
     * @returns {Promise<Object>} AMQP connection
     */
    async getConnection() {
        if (this.connection) {
            return this.connection;
        }

        if (this.isConnecting) {
            // Wait for existing connection attempt
            return new Promise((resolve, reject) => {
                const checkConnection = setInterval(() => {
                    if (this.connection) {
                        clearInterval(checkConnection);
                        resolve(this.connection);
                    } else if (!this.isConnecting) {
                        clearInterval(checkConnection);
                        reject(new Error('Connection failed'));
                    }
                }, 100);
            });
        }

        return this.connect();
    }

    /**
     * Get or create a channel
     * @returns {Promise<Object>} AMQP channel
     */
    async getChannel() {
        if (this.channel) {
            return this.channel;
        }

        const connection = await this.getConnection();
        this.channel = await connection.createChannel();
        
        // Handle channel errors
        this.channel.on('error', (err) => {
            console.error('RabbitMQ channel error:', err);
            this.channel = null;
            // Update telemetry metrics - channel closed
            if (this.telemetryService) {
                this.telemetryService.updateRabbitMQMetrics(null, null, false);
                this.telemetryService.recordError(err, 'rabbitmqChannel');
            }
        });

        this.channel.on('close', () => {
            console.log('RabbitMQ channel closed');
            this.channel = null;
            // Update telemetry metrics - channel closed
            if (this.telemetryService) {
                this.telemetryService.updateRabbitMQMetrics(null, null, false);
            }
        });
        
        // Update telemetry metrics - channel open
        if (this.telemetryService) {
            this.telemetryService.updateRabbitMQMetrics(null, null, true);
        }

        return this.channel;
    }

    /**
     * Establish connection to RabbitMQ
     * @private
     */
    async connect() {
        if (this.isConnecting) {
            return;
        }

        this.isConnecting = true;

        try {
            const connectionString = this.buildConnectionString();
            console.log('Connecting to RabbitMQ...');
            
            this.connection = await amqp.connect(connectionString);
            this.reconnectAttempts = 0;

            // Handle connection events
            this.connection.on('error', (err) => {
                console.error('RabbitMQ connection error:', err);
                this.emit('error', err);
                // Update telemetry metrics - disconnected
                if (this.telemetryService) {
                    this.telemetryService.updateRabbitMQMetrics(false, this.reconnectAttempts, false);
                    this.telemetryService.recordError(err, 'rabbitmqConnection');
                }
                this.handleDisconnect();
            });

            this.connection.on('close', () => {
                console.log('RabbitMQ connection closed');
                this.emit('close');
                // Update telemetry metrics - disconnected
                if (this.telemetryService) {
                    this.telemetryService.updateRabbitMQMetrics(false, this.reconnectAttempts, false);
                }
                this.handleDisconnect();
            });

            console.log('Connected to RabbitMQ successfully');
            this.emit('reconnect');
            this.isConnecting = false;
            
            // Update telemetry metrics - connected
            if (this.telemetryService) {
                this.telemetryService.updateRabbitMQMetrics(true, this.reconnectAttempts, false);
            }

            return this.connection;
        } catch (error) {
            this.isConnecting = false;
            console.error('Failed to connect to RabbitMQ:', error.message);
            
            if (this.reconnectAttempts < this.maxReconnectAttempts) {
                this.reconnectAttempts++;
                console.log(`Reconnecting in ${this.reconnectDelay}ms (attempt ${this.reconnectAttempts}/${this.maxReconnectAttempts})...`);
                
                await new Promise(resolve => setTimeout(resolve, this.reconnectDelay));
                return this.connect();
            } else {
                throw new Error(`Failed to connect to RabbitMQ after ${this.maxReconnectAttempts} attempts`);
            }
        }
    }

    /**
     * Build connection string from config
     * @private
     */
    buildConnectionString() {
        const {
            host = 'localhost',
            port = 5672,
            username = 'guest',
            password = 'guest',
            vhost = '/',
        } = this.config;

        return `amqp://${encodeURIComponent(username)}:${encodeURIComponent(password)}@${host}:${port}/${encodeURIComponent(vhost)}`;
    }

    /**
     * Handle disconnection and attempt reconnection
     * @private
     */
    async handleDisconnect() {
        this.connection = null;
        this.channel = null;

        if (this.reconnectAttempts < this.maxReconnectAttempts) {
            this.reconnectAttempts++;
            console.log(`Attempting to reconnect to RabbitMQ (attempt ${this.reconnectAttempts}/${this.maxReconnectAttempts})...`);
            // Update telemetry metrics - reconnect attempt
            if (this.telemetryService) {
                this.telemetryService.updateRabbitMQMetrics(false, this.reconnectAttempts, false);
            }
            
            setTimeout(() => {
                this.connect().catch(err => {
                    console.error('Reconnection failed:', err.message);
                    // Update telemetry metrics - reconnect failed
                    if (this.telemetryService) {
                        this.telemetryService.recordError(err, 'rabbitmqReconnect');
                    }
                });
            }, this.reconnectDelay);
        }
    }

    /**
     * Ensure queue exists
     * @param {string} queueName - Name of the queue
     * @param {Object} options - Queue options (durable, etc.)
     * @returns {Promise<Object>} Queue assertion result
     */
    async assertQueue(queueName, options = {}) {
        const channel = await this.getChannel();
        const defaultOptions = {
            durable: true, // Queue survives broker restart
        };
        return channel.assertQueue(queueName, { ...defaultOptions, ...options });
    }

    /**
     * Close connection gracefully
     */
    async close() {
        if (this.channel) {
            try {
                await this.channel.close();
            } catch (err) {
                console.error('Error closing channel:', err);
            }
            this.channel = null;
        }

        if (this.connection) {
            try {
                await this.connection.close();
            } catch (err) {
                console.error('Error closing connection:', err);
            }
            this.connection = null;
        }
    }

    /**
     * Add event listener
     * @param {string} event - Event name
     * @param {Function} listener - Event listener
     */
    on(event, listener) {
        if (this.listeners[event]) {
            this.listeners[event].push(listener);
        }
    }

    /**
     * Remove event listener
     * @param {string} event - Event name
     * @param {Function} listener - Event listener
     */
    off(event, listener) {
        if (this.listeners[event]) {
            this.listeners[event] = this.listeners[event].filter(l => l !== listener);
        }
    }

    /**
     * Emit event
     * @private
     */
    emit(event, ...args) {
        if (this.listeners[event]) {
            this.listeners[event].forEach(listener => {
                try {
                    listener(...args);
                } catch (err) {
                    console.error(`Error in event listener for ${event}:`, err);
                }
            });
        }
    }
}

module.exports = RabbitMQPool;

