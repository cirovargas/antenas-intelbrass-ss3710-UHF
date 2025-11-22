/**
 * Event Parser Service
 * Parses key-value formatted event data from RFID devices
 */

/**
 * Converts a key-value line string into an object
 * 
 * Example input:
 * Code=AccessControl;action=Pulse;index=0;data={"UTC":...}
 * 
 * Example output:
 * {
 *   Code: 'AccessControl',
 *   action: 'Pulse',
 *   index: '0',
 *   data: { ... }
 * }
 * 
 * @param {string} line - The key-value line to parse
 * @returns {Object|null} Parsed event object or null if parsing fails
 */
function parseKeyValueLine(line) {
    const result = {};
    const parts = line.split(';');

    for (const part of parts) {
        if (!part.includes('=')) continue;

        const [rawKey, ...rest] = part.split('=');
        const key = rawKey.trim();
        const valueStr = rest.join('=').trim();
        if (!key) continue;

        if (key === 'data') {
            try {
                result[key] = JSON.parse(valueStr);
            } catch {
                // If JSON is malformed (chunked in the middle), store as string
                // This shouldn't happen often - if it does, boundary detection may be incorrect
                result[key] = valueStr;
            }
        } else {
            result[key] = valueStr;
        }
    }

    return Object.keys(result).length ? result : null;
}

/**
 * Processes a single multipart part and extracts the event data
 * 
 * @param {string} url - The source URL of the event
 * @param {string} rawPart - Raw multipart part content (headers + body)
 * @param {Function} onEvent - Callback function called with parsed event data
 */
function processPart(url, rawPart, onEvent) {
    const trimmed = rawPart.trim();
    if (!trimmed) return;

    // Separate headers from body by blank line
    const [rawHeaders, ...bodyParts] = trimmed.split(/\r?\n\r?\n/);
    const body = bodyParts.join('\n\n').trim();
    if (!body) return;

    const event = parseKeyValueLine(body);
    if (!event) return;

    // Optional: Filter by event type
    // if (event.Code !== 'AccessControl') {
    //     return;
    // }

    if (onEvent) {
        onEvent(url, event);
    }
}

module.exports = {
    parseKeyValueLine,
    processPart,
};

