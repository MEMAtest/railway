const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createLinePushStore, cleanLineIds, lineStatusChanges } = require('../push-store');

const validSub = (id = '1') => ({
    endpoint: `https://fcm.googleapis.com/fcm/send/line-test-${id}`,
    keys: { p256dh: 'B' + 'A'.repeat(86), auth: 'C'.repeat(22) }
});

test('cleanLineIds deduplicates, normalises, and drops invalid identifiers', () => {
    assert.deepEqual(cleanLineIds(['Windrush', 'jubilee', 'windrush', '../bad', '', 'southern']), ['windrush', 'jubilee', 'southern']);
});

test('createLinePushStore persists subscriptions across restarts with 0600 permissions', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'line-push-'));
    const file = path.join(dir, 'line-subs.json');
    const now = Date.now();
    const store1 = createLinePushStore(file, now);
    store1.subs.set(validSub().endpoint, {
        subscription: validSub(),
        lineIds: ['windrush', 'jubilee'],
        lastStatuses: { windrush: 'Good Service', jubilee: 'Good Service' },
        updatedAt: now
    });
    store1.save();
    assert.equal(fs.statSync(file).mode & 0o777, 0o600);

    const store2 = createLinePushStore(file, now + 60_000);
    assert.equal(store2.subs.size, 1);
    assert.deepEqual(store2.subs.get(validSub().endpoint).lineIds, ['windrush', 'jubilee']);
    fs.rmSync(dir, { recursive: true, force: true });
});

test('lineStatusChanges notifies once on disruption and once on recovery without repeating', () => {
    const sub = { lineIds: ['windrush', 'jubilee'], lastStatuses: {} };
    // Initial observation seeds baseline silently
    const seed = lineStatusChanges(sub, {
        windrush: { name: 'Windrush', status: 'Good Service' },
        jubilee: { name: 'Jubilee', status: 'Good Service' }
    });
    assert.equal(seed.events.length, 0);
    sub.lastStatuses = seed.nextStatuses;

    // Disruption fires once
    const delayed = lineStatusChanges(sub, {
        windrush: { name: 'Windrush', status: 'Good Service' },
        jubilee: { name: 'Jubilee', status: 'Minor Delays', reason: 'Signal failure at London Bridge.' }
    });
    assert.equal(delayed.events.length, 1);
    assert.equal(delayed.events[0].kind, 'disrupted');
    assert.equal(delayed.events[0].lineId, 'jubilee');
    sub.lastStatuses = delayed.nextStatuses;

    // Unchanged status does not repeat
    const repeat = lineStatusChanges(sub, {
        windrush: { name: 'Windrush', status: 'Good Service' },
        jubilee: { name: 'Jubilee', status: 'Minor Delays', reason: 'Signal failure at London Bridge.' }
    });
    assert.equal(repeat.events.length, 0);

    // Recovery fires once
    const recovered = lineStatusChanges(sub, {
        windrush: { name: 'Windrush', status: 'Good Service' },
        jubilee: { name: 'Jubilee', status: 'Good Service' }
    });
    assert.equal(recovered.events.length, 1);
    assert.equal(recovered.events[0].kind, 'recovered');
    assert.equal(recovered.events[0].lineId, 'jubilee');
});
