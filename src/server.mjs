import http from 'node:http';

/**
 * Create a lightweight HTTP observability server exposing scheduler health and metrics.
 *
 * Routes:
 * - `GET /health` -> `{ status: 'ok', uptimeMs, active, queueDepth }`
 * - `GET /stats`  -> `scheduler.getStats()`
 * - `GET /dlq`    -> `{ count, items: scheduler.getDlq() }`
 *
 * @param {import('./scheduler.mjs').BatchScheduler} scheduler
 * @param {object} [options]
 * @param {number} [options.port=0]
 * @param {string} [options.host='127.0.0.1']
 */
export function createObservabilityServer(scheduler, { port = 0, host = '127.0.0.1' } = {}) {
  if (!scheduler || typeof scheduler.getStats !== 'function') {
    throw new TypeError('createObservabilityServer requires a BatchScheduler instance');
  }

  const startedAt = Date.now();

  const server = http.createServer((req, res) => {
    const url = new URL(req.url ?? '/', `http://${req.headers.host ?? 'localhost'}`);

    if (req.method !== 'GET') {
      res.writeHead(405, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'Method Not Allowed' }));
      return;
    }

    if (url.pathname === '/health') {
      const stats = scheduler.getStats();
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          status: 'ok',
          uptimeMs: Date.now() - startedAt,
          active: stats.active,
          queueDepth: stats.queueDepth,
        }),
      );
      return;
    }

    if (url.pathname === '/stats') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(scheduler.getStats()));
      return;
    }

    if (url.pathname === '/dlq') {
      const items = scheduler.getDlq();
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ count: items.length, items }));
      return;
    }

    res.writeHead(404, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'Not Found' }));
  });

  return {
    server,
    /**
     * Start listening and resolve with `{ port, host, url }`.
     * @returns {Promise<{ port: number, host: string, url: string }>}
     */
    start() {
      return new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, host, () => {
          server.removeListener('error', reject);
          const address = server.address();
          const boundPort = typeof address === 'object' && address ? address.port : port;
          resolve({
            port: boundPort,
            host,
            url: `http://${host}:${boundPort}`,
          });
        });
      });
    },
    /**
     * Close the HTTP server gracefully.
     * @returns {Promise<void>}
     */
    close() {
      return new Promise((resolve, reject) => {
        server.close((err) => {
          if (err) {
            reject(err);
          } else {
            resolve();
          }
        });
      });
    },
  };
}
