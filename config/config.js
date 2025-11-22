/**
 * Configuration module
 * Loads and exports all environment variables and configuration settings
 */

require('dotenv').config();

const config = {
    remoteEndpoint: {
        url: process.env.REMOTE_ENDPOINT_URL,
        user: process.env.REMOTE_ENDPOINT_USER,
        password: process.env.REMOTE_ENDPOINT_PASSWORD,
    },
    event: {
        eventId: process.env.EVENT_ID,
        fieldId: process.env.FIELD_ID,
    },
    group: process.env.GROUP || null,
    refreshInterval: parseInt(process.env.REFRESH_INTERVAL || '30000', 10),
    boundary: process.env.BOUNDARY || '--myboundary',
    telemetry: {
        endpoint: process.env.TELEMETRY_ENDPOINT_URL,
    },
    rabbitmq: {
        host: process.env.RABBITMQ_HOST || 'localhost',
        port: parseInt(process.env.RABBITMQ_PORT || '5672', 10),
        username: process.env.RABBITMQ_USERNAME || 'guest',
        password: process.env.RABBITMQ_PASSWORD || 'guest',
        vhost: process.env.RABBITMQ_VHOST || '/',
        queueName: process.env.RABBITMQ_QUEUE_NAME || 'rfid_events',
        maxReconnectAttempts: parseInt(process.env.RABBITMQ_MAX_RECONNECT_ATTEMPTS || '10', 10),
        reconnectDelay: parseInt(process.env.RABBITMQ_RECONNECT_DELAY || '5000', 10),
    },
    consumer: {
        remoteEndpointUrl: process.env.CONSUMER_REMOTE_ENDPOINT_URL || process.env.REMOTE_ENDPOINT_URL,
        remoteEndpointRfidUrl: process.env.CONSUMER_REMOTE_ENDPOINT_RFID_URL || process.env.CONSUMER_REMOTE_ENDPOINT_RFID_URL,
        remoteEndpointUser: process.env.CONSUMER_REMOTE_ENDPOINT_USER || process.env.REMOTE_ENDPOINT_USER,
        remoteEndpointPassword: process.env.CONSUMER_REMOTE_ENDPOINT_PASSWORD || process.env.REMOTE_ENDPOINT_PASSWORD,
        prefetchCount: parseInt(process.env.CONSUMER_PREFETCH_COUNT || '10', 10),
        eventId: process.env.EVENT_ID,
        fieldId: process.env.FIELD_ID,
    },
};

/**
 * Validates that all required configuration values are present
 * @throws {Error} If required configuration is missing
 */
function validateConfig() {
    const required = [
        'remoteEndpoint.url',
        'remoteEndpoint.user',
        'remoteEndpoint.password',
        'event.eventId',
        'event.fieldId',
    ];

    const missing = required.filter(key => {
        const keys = key.split('.');
        let value = config;
        for (const k of keys) {
            value = value?.[k];
        }
        return !value;
    });

    if (missing.length > 0) {
        throw new Error(`Missing required configuration: ${missing.join(', ')}`);
    }
}

/**
 * Validates consumer-specific configuration
 * @throws {Error} If required consumer configuration is missing
 */
function validateConsumerConfig() {
    const required = [
        'consumer.remoteEndpointUrl',
        'consumer.remoteEndpointUser',
        'consumer.remoteEndpointPassword',
        'consumer.eventId',
        'consumer.fieldId',
    ];

    const missing = required.filter(key => {
        const keys = key.split('.');
        let value = config;
        for (const k of keys) {
            value = value?.[k];
        }
        return !value;
    });

    if (missing.length > 0) {
        throw new Error(`Missing required consumer configuration: ${missing.join(', ')}`);
    }
}

module.exports = {
    config,
    validateConfig,
    validateConsumerConfig,
};

