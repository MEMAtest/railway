'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { validSubscription } = require('./direct-darwin');

const PUSH_TTL_MS = 6 * 60 * 60 * 1000;
const LINE_PUSH_TTL_MS = 30 * 24 * 60 * 60 * 1000;
const MAX_FILE_BYTES = 4 * 1024 * 1024;
const VALID_LINE_ID = /^[a-z0-9-]{1,40}$/;

function cleanLineIds(ids) {
    if (!Array.isArray(ids)) return [];
    return [...new Set(ids.map(x => String(x || '').trim().toLowerCase()).filter(x => VALID_LINE_ID.test(x)))].slice(0, 20);
}

function createPushStore(file, now = Date.now()) {
    if (!file || !path.isAbsolute(file)) throw new Error('Missing absolute push store path');
    const subs = new Map();
    try {
        const info = fs.lstatSync(file);
        if (!info.isFile() || info.size > MAX_FILE_BYTES || (info.mode & 0o077)) throw new Error('Unsafe push store');
        const rows = JSON.parse(fs.readFileSync(file, 'utf8'));
        if (!Array.isArray(rows)) throw new Error('Invalid push store');
        for (const sub of rows.slice(0, 1000)) {
            if (validSubscription(sub?.subscription) && /^[A-Z]{3}$/.test(sub.crs || '')
                && typeof sub.rid === 'string' && Number.isFinite(sub.createdAt) && sub.createdAt <= now
                && now - sub.createdAt <= PUSH_TTL_MS) subs.set(sub.subscription.endpoint, sub);
        }
    } catch (err) {
        if (err.code !== 'ENOENT') throw err;
    }

    function save() {
        const temp = file + '.' + randomUUID() + '.tmp';
        const data = JSON.stringify([...subs.values()]);
        if (Buffer.byteLength(data) > MAX_FILE_BYTES) throw new Error('Push store limit');
        fs.writeFileSync(temp, data, { mode: 0o600, flag: 'wx' });
        try { fs.renameSync(temp, file); }
        catch (err) {
            try { fs.unlinkSync(temp); } catch (_) { /* retain original error */ }
            throw err;
        }
    }

    save();
    return { subs, save };
}

function createLinePushStore(file, now = Date.now()) {
    if (!file || !path.isAbsolute(file)) throw new Error('Missing absolute line push store path');
    const subs = new Map();
    try {
        const info = fs.lstatSync(file);
        if (!info.isFile() || info.size > MAX_FILE_BYTES || (info.mode & 0o077)) throw new Error('Unsafe line push store');
        const rows = JSON.parse(fs.readFileSync(file, 'utf8'));
        if (!Array.isArray(rows)) throw new Error('Invalid line push store');
        for (const sub of rows.slice(0, 1000)) {
            const lineIds = cleanLineIds(sub?.lineIds);
            if (validSubscription(sub?.subscription) && lineIds.length > 0
                && Number.isFinite(sub.updatedAt) && sub.updatedAt <= now
                && now - sub.updatedAt <= LINE_PUSH_TTL_MS) {
                const lastStatuses = (sub.lastStatuses && typeof sub.lastStatuses === 'object') ? { ...sub.lastStatuses } : {};
                subs.set(sub.subscription.endpoint, { subscription: sub.subscription, lineIds, lastStatuses, updatedAt: sub.updatedAt });
            }
        }
    } catch (err) {
        if (err.code !== 'ENOENT') throw err;
    }

    function save() {
        const temp = file + '.' + randomUUID() + '.tmp';
        const data = JSON.stringify([...subs.values()]);
        if (Buffer.byteLength(data) > MAX_FILE_BYTES) throw new Error('Line push store limit');
        fs.writeFileSync(temp, data, { mode: 0o600, flag: 'wx' });
        try { fs.renameSync(temp, file); }
        catch (err) {
            try { fs.unlinkSync(temp); } catch (_) { /* retain original error */ }
            throw err;
        }
    }

    save();
    return { subs, save };
}

function lineStatusChanges(sub, currentMap) {
    const events = [];
    const nextStatuses = { ...(sub.lastStatuses || {}) };
    for (const id of sub.lineIds || []) {
        const cur = currentMap[id];
        if (!cur || !cur.status) continue;
        const prev = nextStatuses[id];
        const curStatus = cur.status;
        nextStatuses[id] = curStatus;
        if (!prev) continue; // first observation seeds baseline without noisy alert
        if (prev === curStatus) continue;
        const isGood = curStatus === 'Good Service';
        const wasGood = prev === 'Good Service';
        if (!isGood) {
            events.push({ kind: 'disrupted', lineId: id, name: cur.name || id, status: curStatus, reason: cur.reason || '' });
        } else if (!wasGood && isGood) {
            events.push({ kind: 'recovered', lineId: id, name: cur.name || id, status: curStatus, reason: '' });
        }
    }
    return { events, nextStatuses };
}

module.exports = { createPushStore, createLinePushStore, cleanLineIds, lineStatusChanges, PUSH_TTL_MS, LINE_PUSH_TTL_MS };
