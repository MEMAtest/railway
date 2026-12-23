'use strict';
const assert = require('node:assert/strict');
const { test } = require('node:test');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const direct = require('../direct-darwin');
const { createPushStore, PUSH_TTL_MS } = require('../push-store');

const now = Date.parse('2026-12-23T12:00:00Z');
const subscription = { endpoint: 'https://fcm.googleapis.com/fcm/send/fixture',
    keys: { auth: 'A'.repeat(22), p256dh: 'B'.repeat(87) } };

test('Kafka uses an explicit complete RDM subscription, including its exact group and topic', () => {
    const env = { KAFKA_USERNAME: 'fixture', KAFKA_PASSWORD: 'fixture-secret',
        KAFKA_BROKERS: 'stream.example.test:9092', KAFKA_GROUP_ID: 'fixture-group', KAFKA_TOPIC: 'fixture-topic' };
    assert.equal(direct.settings(env).configured, true);
    for (const name of Object.keys(env)) assert.equal(direct.settings({ ...env, [name]: '' }).configured, false);
    assert.equal(direct.settings(env).sasl.mechanism, 'plain');
});

test('only recent valid train-update frames count toward Darwin readiness', () => {
    const update = { uR: { TS: { rid: 'fictional', Location: [] } }, ts: '2026-12-23T11:59:55Z' };
    const record = value => ({ value: Buffer.from(JSON.stringify(value)), timestamp: String(now) });
    assert.deepEqual(direct.decodeUpdate(record({ bytes: JSON.stringify(update) }), now)?.data, update);
    assert.equal(direct.decodeUpdate(record({ bytes: '{' }), now), null);
    assert.equal(direct.decodeUpdate(record({ uR: {}, ts: '2026-12-22T12:00:00Z' }), now), null);
    assert.equal(direct.decodeUpdate(record({ unrecognized: true }), now), null);
    assert.equal(direct.decodeBootstrap(record({ bytes: JSON.stringify({ ...update, ts: '2026-12-23T11:15:00Z' }) }), now)?.live, false);
    assert.equal(direct.decodeBootstrap(record({ bytes: JSON.stringify(update) }), now)?.live, true);
    assert.equal(direct.boardReady(true, new Date(now - 91_000), now), false);
    assert.equal(direct.boardReady(false, new Date(now), now), false);
    assert.equal(direct.boardReady(true, new Date(now - 1000), now), true);
});

test('forecast never uses an actual or delayed-without-estimate time as the future departure', () => {
    assert.equal(direct.forecast({ et: '12:30' }), '12:30');
    assert.equal(direct.forecast({ wet: '12:32:30' }), '12:32');
    assert.equal(direct.forecast({ et: '12:30', at: '12:27' }), null);
    assert.equal(direct.status({ et: '12:30', delayed: 'true' }, false), 'delayed_no_estimate');
    assert.equal(direct.status(null, true), 'cancelled');
    assert.equal(direct.forecast({ et: '28:74' }), null);
});

test('suppressed platforms are never published, and event decisions de-duplicate changes', () => {
    const row = { platform: '2', forecastStatus: 'forecast', cancelled: false };
    assert.equal(direct.publicPlatform({ '': '2', cisPlatsup: 'true' }), null);
    assert.equal(direct.publicPlatform({ '': '2', platsup: true }), null);
    assert.equal(direct.publicPlatform({ '': '2', platsup: 'false' }), '2');
    assert.deepEqual(direct.alertChange({ lastPlat: '1' }, row), { kind: 'changed', platform: '2', previous: '1' });
    assert.equal(direct.alertChange({ lastPlat: '2' }, row), null);
    assert.equal(direct.alertChange({}, { ...row, forecastStatus: 'actual' }), null);
    assert.deepEqual(direct.alertChange({}, { ...row, cancelled: true }), { kind: 'cancelled' });
    assert.equal(direct.alertChange({ lastCancelled: true }, { ...row, cancelled: true }), null);
});

test('train alert registry keeps confirmed state across a restart and drops expired subscriptions', t => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'journey-push-test-'));
    t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
    const file = path.join(dir, 'alerts.json');
    const store = createPushStore(file, now);
    store.subs.set(subscription.endpoint, { subscription, rid: 'fixture', crs: 'PNE', lastPlat: '2', createdAt: now });
    store.save();
    assert.equal(fs.statSync(file).mode & 0o777, 0o600);
    assert.equal(createPushStore(file, now + 1000).subs.get(subscription.endpoint).lastPlat, '2');
    assert.equal(createPushStore(file, now + PUSH_TTL_MS + 1).subs.size, 0);
    assert.equal(direct.validSubscription(subscription), true);
    assert.equal(direct.validSubscription({ ...subscription, endpoint: 'https://example.test/sub' }), false);
});

test('tsTerminus extracts only genuine terminating TS stops (arrival without departure or pass)', () => {
    assert.equal(direct.tsTerminus([
        { tpl: 'PNGEE', pta: '18:00', ptd: '18:01' },
        { tpl: 'VICTRIC', pta: '18:22' }
    ]), 'VICTRIC');
    assert.equal(direct.tsTerminus([
        { tpl: 'PNGEE', pta: '18:00', ptd: '18:01' },
        { tpl: 'BRIXTON', wtp: '18:14' }
    ]), null);
    assert.equal(direct.tsTerminus([{ tpl: 'LNDNBDE', wta: '18:05', wtd: '18:06', pta: '18:05', ptd: '18:06' }]), null);
});
