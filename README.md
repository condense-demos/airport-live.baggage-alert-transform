# airport-live.baggage-alert-transform

Condense transform: alerts on bags not loaded close to departure.

Reads `airport.live.baggage.scans`, writes `airport.live.baggage.alerts`. Alerts when a bag is not loaded and its flight leaves in under 15 minutes.

Set `KAFKA_BROKERS`, `KAFKA_USERNAME` and `KAFKA_PASSWORD` (see `condense.env.json`), then:

```
npm install
npm start
```
