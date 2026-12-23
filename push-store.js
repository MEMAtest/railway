'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { validSubscription } = require('./direct-darwin');

const PUSH_TTL_MS = 6 * 60 * 60 * 1000;
const MAX_FILE_BYTES = 4 * 1024 * 1024;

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

module.exports = { createPushStore, PUSH_TTL_MS };
