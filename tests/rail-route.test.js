'use strict';
const assert = require('node:assert/strict');
const { test } = require('node:test');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const direct = require('../direct-darwin');

const dir = path.resolve(__dirname, '..');
const now = Date.parse('2026-12-23T12:00:00Z');

function harness() {
    const handlers = new Map(), deliveries = [];
    const app = {
        get: (route, handler) => handlers.set('GET ' + route, handler),
        post: (route, handler) => handlers.set('POST ' + route, handler),
        use() {}, listen() {}
    };
    const express = Object.assign(() => app, { json: () => {} });
    const dependencies = {
        express, cors: () => {}, kafkajs: { Kafka: class {} },
        './direct-darwin': { ...direct, boardReady: (connected, lastUpdate) => direct.boardReady(connected, lastUpdate, now) },
        'web-push': { setVapidDetails() {}, async sendNotification(_, payload) { deliveries.push(JSON.parse(payload)); } },
        './push-store': { PUSH_TTL_MS: 21600000, createPushStore: () => ({ subs: new Map(), save() {} }) }
    };
    class FixedDate extends Date {
        constructor(...args) { super(...(args.length ? args : [now])); }
        static now() { return now; }
    }
    const context = {
        __dirname: dir, module: { exports: {} }, Date: FixedDate,
        require: name => dependencies[name] || require(name.startsWith('./') ? path.join(dir, name) : name),
        console: { log() {}, error() {}, warn() {} },
        process: { env: { VAPID_PUBLIC_KEY: 'fixture', VAPID_PRIVATE_KEY: 'fixture', PUSH_SUBSCRIPTIONS_FILE: '/fake/alerts' }, on() {} },
        setInterval() {}, fetch: async () => { throw new Error('External network forbidden in test'); }
    };
    vm.runInNewContext(fs.readFileSync(path.join(dir, 'index.js'), 'utf8'), context);
    const update = (uR, ts = '2026-12-23T11:59:50Z') => context.processDarwinMessage({
        value: Buffer.from(JSON.stringify({ bytes: JSON.stringify({ ts, uR }) }))
    });
    return {
        update, deliveries,
        async call(route, { query = {}, body = {} } = {}) {
            let status = 200, result;
            const res = { set() {}, status(code) { status = code; return res; }, json(value) { result = value; return res; } };
            await handlers.get(route)({ query, body }, res);
            return { status, body: result };
        }
    };
}

test('only direct forecasts arm station-bound alerts; changes and cancellation are delivered once', async () => {
    const h = harness();
    const board = () => h.call('GET /api/board', { query: { crs: 'PNE', direct: '1' } });
    const subscribe = body => h.call('POST /api/push/subscribe', { body });
    assert.equal((await board()).status, 503);
    assert.equal((await h.call('GET /api/push/vapid')).body.enabled, false);
    assert.equal((await subscribe({})).status, 503);
    const rid = 'fixture-service';
    h.update({ schedule: { rid, OR: { tpl: 'PNGEE', ptd: '12:05', plat: '1' }, DT: { tpl: 'VICTRIA', pta: '12:25' } } });
    const train = dep => ({ TS: { rid, Location: { tpl: 'PNGEE', ...dep } } });
    h.update(train({ dep: { et: '12:07' } }));
    const ready = await board();
    assert.equal(ready.status, 200, JSON.stringify(ready.body));
    assert.equal(ready.body.source, 'darwin');
    assert.equal(ready.body.departures[0].expectedTime, '12:07');
    assert.equal(ready.body.departures[0].platform, '1');
    assert.equal((await h.call('GET /api/service', { query: { rid } })).body.callingPoints[1].crs, 'VIC');
    const sub = { endpoint: 'https://fcm.googleapis.com/fcm/send/fixture',
        keys: { p256dh: 'B'.repeat(87), auth: 'A'.repeat(22) } };
    assert.equal((await subscribe({ subscription: sub, crs: 'ANZ', rid })).status, 409);
    assert.equal((await subscribe({ subscription: sub, crs: 'PNE', rid })).status, 200);
    h.update(train({ plat: { '': '2', cisPlatsup: true } }));
    assert.equal((await board()).body.departures[0].platform, null);
    assert.equal(h.deliveries.length, 0);
    h.update(train({ plat: { '': '2' } }));
    h.update(train({ plat: { '': '2' } }));
    h.update(train({ plat: { '': '3' } }), '2026-12-23T11:59:49Z');
    h.update(train({ plat: { '': '3' }, can: true }));
    h.update(train({ can: true }));
    assert.equal(h.deliveries.length, 2);
    assert.match(h.deliveries[0].body, /Platform 2/);
    assert.match(h.deliveries[1].body, /cancelled/);
    await h.call('POST /api/push/unsubscribe', { body: { endpoint: sub.endpoint } });
    h.update(train({ plat: { '': '1' }, can: false }));
    assert.equal(h.deliveries.length, 2);
});
