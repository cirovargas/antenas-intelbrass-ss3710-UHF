/**
 * Request Loop Manager Service
 * Manages continuous HTTP request loops for multiple endpoints
 */

const request = require('request');
const { processBuffer } = require('./bufferProcessor');
const { processPart } = require('./eventParser');

/**
 * Creates a new RequestLoopManager instance
 * @param {Object} options - Configuration options
 * @param {string} options.defaultBoundary - Default boundary for multipart streams
 * @param {Function} options.onEvent - Optional callback for processed events (url, event)
 */
class RequestLoopManager {
    constructor(options = {}) {
        this.activeLoops = new Map(); // key: url, value: { auth, buffer, boundary, active, currentRequest }
        this.defaultBoundary = options.defaultBoundary || '--myboundary';
        this.onEvent = options.onEvent || null;
        this.refreshCount = 0; // Track number of refreshes
        this.telemetryService = null; // Will be set externally
    }

    /**
     * Set telemetry service for metrics tracking
     */
    setTelemetryService(telemetryService) {
        this.telemetryService = telemetryService;
    }

    /**
     * Start a continuous request loop for a specific host
     * @param {string} url - The endpoint URL to connect to
     * @param {Object} auth - Authentication credentials
     */
    startRequestLoop(url, auth) {
        if (this.activeLoops.has(url)) {
            console.log(`Request loop already active for: ${url}`);
            return;
        }

        console.log(`Starting request loop for: ${url}`);

        const loopData = {
            auth: auth,
            buffer: '',
            boundary: this.defaultBoundary,
            active: true,
            currentRequest: null,
        };

        this.activeLoops.set(url, loopData);

        // Start the first request
        this._makeRequest(url, loopData);
    }

    /**
     * Make a single request to a host and automatically start the next one when it completes
     * @private
     * @param {string} url - The endpoint URL
     * @param {Object} loopData - The loop data object
     */
    _makeRequest(url, loopData) {
        if (!loopData.active) {
            console.log(`Loop stopped for: ${url}`);
            return;
        }

        console.log(`Making request to: ${url}`);

        const req = request.get(url, {
            auth: loopData.auth,
            timeout: 0,
            strictSSL: false,
            headers: {
                Accept: 'multipart/x-mixed-replace;boundary=myboundary',
            },
        })
            .on('response', (res) => {
                console.log(`Connected to ${url}. Status:`, res.statusCode);

                // Extract boundary from header if it exists
                const ct = res.headers['content-type'] || '';
                const match = ct.match(/boundary=([^;]+)/i);
                if (match) {
                    loopData.boundary = '--' + match[1];
                    console.log(`Using detected boundary for ${url}:`, loopData.boundary);
                }
            })
            .on('data', (chunk) => {
                loopData.buffer += chunk.toString('utf8');
                loopData.buffer = processBuffer(
                    loopData.buffer,
                    loopData.boundary,
                    url,
                    (partUrl, part) => {
                        processPart(partUrl, part, this.onEvent);
                    }
                );
            })
            .on('error', (err) => {
                console.error(`Error on request to ${url}:`, err.message);
                // Record error in telemetry
                if (this.telemetryService) {
                    this.telemetryService.recordError(err, `requestLoop:${url}`);
                }
                // Restart the request loop after a short delay
                setTimeout(() => this._makeRequest(url, loopData), 1000);
            })
            .on('end', () => {
                console.log(`Connection ended for ${url}. Restarting...`);
                // Immediately start a new request
                this._makeRequest(url, loopData);
            });

        loopData.currentRequest = req;
    }

    /**
     * Stop a request loop for a specific URL
     * @param {string} url - The endpoint URL to stop
     */
    stopRequestLoop(url) {
        const loopData = this.activeLoops.get(url);
        if (!loopData) {
            return;
        }

        console.log(`Stopping request loop for: ${url}`);
        loopData.active = false;

        // Abort the current request if it exists
        if (loopData.currentRequest) {
            loopData.currentRequest.abort();
        }

        this.activeLoops.delete(url);
    }

    /**
     * Update the active request loops based on the new endpoint list
     * @param {Array} endpoints - Array of endpoint objects with url and auth properties
     */
    updateRequestLoops(endpoints) {
        console.log('Updating request loops...');
        const newUrls = new Set(endpoints.map(e => e.url));
        const currentUrls = new Set(this.activeLoops.keys());

        // Stop loops for URLs that are no longer in the list
        for (const url of currentUrls) {
            if (!newUrls.has(url)) {
                this.stopRequestLoop(url);
            }
        }

        // Start loops for new URLs
        for (const endpoint of endpoints) {
            if (!currentUrls.has(endpoint.url)) {
                this.startRequestLoop(endpoint.url, endpoint.auth);
            }
        }
        
        // Increment refresh count and update telemetry
        this.refreshCount++;
        if (this.telemetryService) {
            this.telemetryService.updateRequestLoopMetrics(
                this.getActiveLoopCount(),
                1, // refresh count increment
                endpoints
            );
        }
    }

    /**
     * Get the number of active request loops
     * @returns {number} Number of active loops
     */
    getActiveLoopCount() {
        return this.activeLoops.size;
    }

    /**
     * Stop all active request loops
     */
    stopAll() {
        const urls = Array.from(this.activeLoops.keys());
        urls.forEach(url => this.stopRequestLoop(url));
    }
}

module.exports = RequestLoopManager;

