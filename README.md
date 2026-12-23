# Journey Hub rail service

The production rail adapter consumes the [Rail Data Marketplace Darwin Push Port](https://raildata.org.uk/dataProduct/P-d3bf124c-1058-4040-8a62-87181a877d59/overview) and serves departure boards, calling points and opt-in browser train alerts.

## Direct-feed setup

- Sign in to Rail Data Marketplace and subscribe to **Darwin Real Time Train Information**, using the production JSON topic shown under Pub/Sub. Use its exact broker, topic and consumer group, not the examples in older SDK repos. Configure `KAFKA_BROKERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID`, `KAFKA_USERNAME`, and `KAFKA_PASSWORD` privately on the host. Do not run two consumers in the production subscription group at the same time.
- Retain the existing VAPID identity. Configure `PUSH_SUBSCRIPTIONS_FILE` to an absolute file in a dedicated protected persistent mount writable only by the service. The file has mode 0600 and includes short-lived browser push subscription details. Reuse the mount when replacing a single service instance; never commit it. Without writable storage and a healthy direct feed, new alerts stay disabled.
- Leave `HUXLEY_FALLBACK` unset. The direct-only board query `/api/board?crs=PNE&direct=1` will never return a community proxy response. Warm station boards can take time to fill after connecting; a healthy Kafka connection alone does not prove board coverage. Do not switch production traffic until verified boards and calling points are observed.

## Acceptance gates

1. Run `node --test tests/*.test.js`. Fixtures exercise HTTP handlers and alert decisions without contacting anyone's device.
2. On a candidate with the actual production subscriber, verify `/health` shows direct readiness, advances message count and advances the source timestamp. Check PNE, PNW, ANZ, BIK and NWD twice against National Rail, including a platform and a calling pattern. If the stream is healthy but fails board coverage after warm-up, leave the app fallback in place and investigate the source bootstrap separately.
3. Confirm the deployed web build renders those direct boards without the Trainiac label, at desktop and phone widths. Separately run the updated, signed Android APK on a device with one rail Next up widget and one rail Departures board; check the displayed source, manual refresh, expiry, and an observed scheduled update. Do not count web or JVM tests as device acceptance.
4. In a supported browser or installed PWA, arm and remove a disposable train subscription. Rehearse a platform change and cancellation with an isolated test subscription before claiming delivery. Never inject fictional railway changes into a production board or send a synthetic notification to existing subscribers. Android WebView alone does not establish browser push support.
