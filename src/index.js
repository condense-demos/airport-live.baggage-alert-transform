// Transform: airport.live.baggage.scans -> airport.live.baggage.alerts
import { log, kafka, ensureTopics, startHealth, onShutdown } from './common.js';
import { createTracker } from './alerts.js';

const TOPIC_IN = 'airport.live.baggage.scans';
const TOPIC_OUT = 'airport.live.baggage.alerts';
const WINDOW_MIN = 15;
const CHECK_MS = 5000; // a stuck bag sends no more scans, so the clock has to be checked too
const GROUP_ID = 'airport-live.baggage-alert-transform';

const tracker = createTracker({ windowMin: WINDOW_MIN });
const k = kafka(GROUP_ID);
await ensureTopics(k, [TOPIC_IN, TOPIC_OUT]);
const producer = k.producer();
const consumer = k.consumer({ groupId: GROUP_ID });
await producer.connect();
await consumer.connect();
await consumer.subscribe({ topic: TOPIC_IN });

let consumed = 0, raised = 0, lastError = null;

async function check() {
  for (const a of tracker.due()) {
    try {
      await producer.send({ topic: TOPIC_OUT, messages: [{ key: a.bagId, value: JSON.stringify(a) }] });
      raised++;
      lastError = null;
      log('warn', `ALERT ${a.airport} flight ${a.flight}: bag ${a.bagId} NOT LOADED (last seen ${a.lastCheckpoint}), departs in ${a.minutesToDeparture} min`);
    } catch (e) {
      lastError = e.message;
      log('error', `publish failed: ${e.message}`);
    }
  }
}

await consumer.run({
  eachMessage: async ({ message }) => {
    let scan;
    try { scan = JSON.parse(message.value.toString()); } catch { return; }
    tracker.add(scan);
    consumed++;
  },
});

startHealth(() => ({ consumed, raised, lastError }));
log('info', `baggage alert transform started: ${TOPIC_IN} -> ${TOPIC_OUT}, alert under ${WINDOW_MIN} min`);
const timer = setInterval(check, CHECK_MS);
const beat = setInterval(() => log('info', `watching: ${consumed} scans read, ${raised} alerts raised`), 30000);
onShutdown(async () => { clearInterval(timer); clearInterval(beat); await consumer.disconnect(); await producer.disconnect(); });
