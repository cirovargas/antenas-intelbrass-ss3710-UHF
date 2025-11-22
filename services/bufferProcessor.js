/**
 * Buffer Processor Service
 * Handles processing of multipart/x-mixed-replace stream buffers
 */

/**
 * Processes the buffer to extract complete multipart parts
 * 
 * Each boundary marks the START of a new part.
 * The previous part ends immediately before the next boundary.
 * 
 * Example format:
 * --myboundary\r\n
 * headers...\r\n
 * \r\n
 * body...\r\n
 * --myboundary\r\n
 * headers...\r\n
 * ...
 * 
 * @param {string} buffer - The accumulated buffer content
 * @param {string} boundary - The boundary marker (e.g., '--myboundary')
 * @param {string} url - The source URL for logging/context
 * @param {Function} onPart - Callback function called for each complete part
 * @returns {string} The remaining incomplete buffer content
 */
function processBuffer(buffer, boundary, url, onPart) {
    let idx;

    while ((idx = buffer.indexOf(boundary)) !== -1) {
        const part = buffer.slice(0, idx);
        buffer = buffer.slice(idx + boundary.length);

        // The first occurrence typically generates an empty part - we ignore it
        if (part.trim()) {
            onPart(url, part);
        }
    }

    // Important:
    // What remains in buffer here is an INCOMPLETE piece of the next part.
    // We only process it when we find the next boundary.
    return buffer;
}

module.exports = {
    processBuffer,
};

