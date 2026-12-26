// Shared runtime helpers: config, logging, Kafka wiring, health endpoint.
// Deliberately tiny so the connector logic stays the focus of each repo.
import http from 'node:http';
import kafkajs from 'kafkajs';
const { Kafka, logLevel } = kafkajs;

export const env = (name) => process.env[name] || '';

const SERVICE = 'baggage-alert-transform';
export const log = (level, msg) =>
  console.log(`${new Date().toISOString().slice(11, 19)} ${level.toUpperCase().padEnd(5)} ${msg}`);

export function kafka(clientId) {
  const brokers = env('KAFKA_BROKERS').split(',').map((s) => s.trim()).filter(Boolean);
  if (!brokers.length || !env('KAFKA_USERNAME') || !env('KAFKA_PASSWORD')) {
    throw new Error('Set KAFKA_BROKERS, KAFKA_USERNAME and KAFKA_PASSWORD');
  }
  return new Kafka({
    clientId,
    brokers,
    ssl: false, // the cluster listener is SASL without TLS
    sasl: { mechanism: 'scram-sha-512', username: env('KAFKA_USERNAME'), password: env('KAFKA_PASSWORD') },
    logLevel: logLevel.ERROR,
    logCreator: () => ({ log: entry }) => log('error', `kafka: ${entry.message}`),
    retry: { retries: 12, initialRetryTime: 300 },
  });
}

/** Create missing topics at startup. */
export async function ensureTopics(k, topics) {
  const admin = k.admin();
  await admin.connect();
  try {
    const existing = new Set(await admin.listTopics());
    const missing = topics.filter((t) => !existing.has(t));
    if (missing.length) await admin.createTopics({ topics: missing.map((topic) => ({ topic, numPartitions: 1 })), waitForLeaders: true });
  } catch (e) {
    log('warn', `topic bootstrap skipped: ${e.message}`);
  } finally {
    await admin.disconnect();
  }
}

/** Liveness/readiness probe for container platforms. */
export function startHealth(getStatus = () => ({})) {
  const port = 8080;
  http
    .createServer((req, res) => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, service: SERVICE, ...getStatus() }));
    })
    .listen(port, () => log('info', `health endpoint on :${port}`));
}

export function onShutdown(fn) {
  let done = false;
  const h = async (sig) => {
    if (done) return;
    done = true;
    log('info', `shutting down (${sig})`);
    try { await fn(); } catch (e) { log('error', `shutdown error: ${e.message}`); }
    process.exit(0);
  };
  process.on('SIGINT', () => h('SIGINT'));
  process.on('SIGTERM', () => h('SIGTERM'));
}
