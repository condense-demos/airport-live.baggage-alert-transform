/** Remembers where each bag is and reports the ones at risk of missing their flight. */
export function createTracker({ windowMin = 15 } = {}) {
  const bags = new Map();

  return {
    add(scan) {
      const departs = Date.parse(scan?.departureTime);
      if (!scan?.bagId || !scan.flight || !scan.checkpoint || Number.isNaN(departs)) return;
      const key = `${scan.bagId}|${scan.flight}`;
      const prev = bags.get(key);
      const loaded = prev?.loaded || scan.checkpoint === 'LOADED'; // a late, out-of-order scan cannot unload a bag
      bags.set(key, { scan, departs, loaded, alerted: prev?.alerted ?? false });
    },

    /** One alert per bag, once departure is under windowMin away. Departed flights are forgotten. */
    due(now = Date.now()) {
      const alerts = [];
      for (const [key, b] of bags) {
        const left = b.departs - now;
        if (left <= 0) { bags.delete(key); continue; }
        if (b.loaded || b.alerted || left >= windowMin * 60000) continue;
        b.alerted = true;
        const { bagId, flight, airport, checkpoint, departureTime } = b.scan;
        alerts.push({
          eventType: 'BAG_NOT_LOADED',
          severity: 'CRITICAL',
          bagId,
          flight,
          airport,
          lastCheckpoint: checkpoint,
          departureTime,
          minutesToDeparture: Math.floor(left / 6000) / 10,
          raisedAt: new Date(now).toISOString(),
        });
      }
      return alerts;
    },

    get size() { return bags.size; },
  };
}
