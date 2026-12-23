'use strict';

const MAX_FEED_AGE_MS = 90_000;
const flag = value => value === true || value === 'true' || value === 1 || value === '1';
const clock = value => typeof value === 'string' && /^(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d)?$/.test(value) ? value.slice(0, 5) : null;

function settings(env) {
    const brokers = (env.KAFKA_BROKERS || '').split(',').map(x => x.trim()).filter(Boolean);
    const groupId = (env.KAFKA_GROUP_ID || '').trim();
    const topic = (env.KAFKA_TOPIC || '').trim();
    const username = (env.KAFKA_USERNAME || '').trim();
    const password = (env.KAFKA_PASSWORD || '').trim();
    const configured = !!(brokers.length && groupId && topic && username && password);
    return { configured, brokers, groupId, topic, sasl: { mechanism: 'plain', username, password } };
}

function decodeBootstrap(message, now = Date.now(), maxAgeMs = 4 * 60 * 60 * 1000) {
    try {
        const record = JSON.parse(message.value.toString('utf8'));
        const data = typeof record.bytes === 'string' ? JSON.parse(record.bytes) : record;
        if (!data?.uR || typeof data.uR !== 'object' || Array.isArray(data.uR)) return null;
        if (!['TS', 'schedule', 'OW', 'formationLoading', 'association'].some(key => data.uR[key] != null)) return null;
        const sourceTime = data.ts == null ? Number(message.timestamp) : Date.parse(data.ts);
        if (!Number.isFinite(sourceTime) || sourceTime < now - maxAgeMs || sourceTime > now + 30_000) return null;
        const live = sourceTime >= now - MAX_FEED_AGE_MS;
        return { data, sourceTime, live };
    } catch (_) {
        return null;
    }
}

function decodeUpdate(message, now = Date.now()) {
    const decoded = decodeBootstrap(message, now, MAX_FEED_AGE_MS);
    return decoded && decoded.live ? { data: decoded.data, sourceTime: decoded.sourceTime } : null;
}

function status(dep, cancelled) {
    if (cancelled) return 'cancelled';
    if (dep && typeof dep === 'object') {
        if (clock(dep.at ?? dep['@at'])) return 'actual';
        if (flag(dep.delayed ?? dep['@delayed'])) return 'delayed_no_estimate';
        if (clock(dep.et ?? dep['@et'] ?? dep.wet ?? dep['@wet'])) return 'forecast';
    }
    return 'no_information';
}

function forecast(dep) {
    return status(dep, false) === 'forecast' ? clock(dep.et ?? dep['@et'] ?? dep.wet ?? dep['@wet']) : null;
}

function boardReady(kafkaConnected, lastUpdate, now = Date.now()) {
    const at = lastUpdate?.getTime();
    return !!kafkaConnected && Number.isFinite(at) && at >= now - MAX_FEED_AGE_MS && at <= now + 30_000;
}

function publicPlatform(plat) {
    if (typeof plat === 'string') return /^[0-9]{1,3}[A-Za-z]?$/.test(plat) ? plat : null;
    if (!plat || flag(plat.platsup ?? plat['@platsup']) || flag(plat.cisPlatsup ?? plat['@cisPlatsup'])) return null;
    const value = plat[''] ?? plat['#text'] ?? plat.plat;
    return typeof value === 'string' && /^[0-9]{1,3}[A-Za-z]?$/.test(value) ? value : null;
}

function alertChange(previous, row) {
    if (row.forecastStatus === 'actual') return null;
    if (row.cancelled) return previous.lastCancelled ? null : { kind: 'cancelled' };
    if (!row.platform || row.platform === previous.lastPlat) return null;
    return { kind: previous.lastPlat ? 'changed' : 'assigned', platform: row.platform, previous: previous.lastPlat };
}

function validSubscription(subscription) {
    const { endpoint, keys } = subscription || {};
    if (typeof endpoint !== 'string' || endpoint.length > 2048
        || !/^[A-Za-z0-9_-]{87}$/.test(keys?.p256dh || '') || !/^[A-Za-z0-9_-]{22}$/.test(keys?.auth || '')) return false;
    try {
        const url = new URL(endpoint);
        return url.protocol === 'https:' && !url.port && !url.username && !url.password && !url.hash
            && ['fcm.googleapis.com', 'updates.push.services.mozilla.com', 'web.push.apple.com'].includes(url.hostname);
    } catch (_) {
        return false;
    }
}

function tsTerminus(locations) {
    if (!Array.isArray(locations) || !locations.length) return null;
    for (let i = locations.length - 1; i >= 0; i--) {
        const loc = locations[i];
        if (!loc || !loc.tpl) continue;
        if ((loc.pta || loc.wta) && !loc.ptd && !loc.wtd && !loc.wtp) return loc.tpl;
    }
    return null;
}

module.exports = { alertChange, boardReady, clock, decodeBootstrap, decodeUpdate, flag, forecast, publicPlatform, settings, status, tsTerminus, validSubscription };
