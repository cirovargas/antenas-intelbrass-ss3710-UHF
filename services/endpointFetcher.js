/**
 * Endpoint Fetcher Service
 * Handles fetching the list of endpoints from the remote API
 */

const request = require('request');

/**
 * Fetches the list of URLs and their authentication data from the remote endpoint
 * @param {Object} config - Configuration object containing remote endpoint settings
 * @returns {Promise<Array>} Array of endpoint objects with url and auth properties
 * @throws {Error} If the request fails or response is invalid
 */
async function fetchEndpointList(config) {
    return new Promise((resolve, reject) => {
        // Build URL with group parameter if specified
        let url = config.remoteEndpoint.url;
        if (config.group) {
            url = `${url}/${encodeURIComponent(config.group)}`;
        }

        request.get(url, {
            json: true,
            timeout: 5000,
            headers: {
                'event-id': config.event.eventId,
                'field-id': config.event.fieldId,
            },
            auth: {
                user: config.remoteEndpoint.user,
                pass: config.remoteEndpoint.password,
                sendImmediately: false,
            },
            strictSSL: false,
        }, (error, response, body) => {
            if (error) {
                console.error('Error fetching endpoint list:', error.message);
                reject(error);
                return;
            }

            if (response.statusCode !== 200) {
                console.error('Failed to fetch endpoint list. Status:', response.statusCode);
                reject(new Error(`HTTP ${response.statusCode}`));
                return;
            }

            if (!Array.isArray(body)) {
                console.error('Invalid response format. Expected array, got:', typeof body);
                reject(new Error('Invalid response format'));
                return;
            }

            resolve(body);
        });
    });
}

module.exports = {
    fetchEndpointList,
};

