// Tests of the Catalogue page's pure helpers: `node --test 'ui/*.test.mjs'`.
// Not embedded in the hub (src/assets.rs excludes `*.test.mjs`).

import { test } from 'node:test';
import assert from 'node:assert/strict';

import {
  POLICIES, auditSubject, contractRef, historyRows, lifecycleSpec, lostBanner, verdictSpec, versionsToCompare,
} from './catalogview.js';

const live = {
  entries: [
    { type: 'orders.PlaceOrder', kind: 'command', payloadVersion: 2, responseVersion: 1, payloadHash: 'p2', responseHash: 'r1' },
  ],
  events: [
    { type: 'orders.OrderPlaced', version: 1, hash: 'e1' },
  ],
};

const version = (type, kind, payloadVersion, responseVersion, payloadHash, responseHash, lastSeen) => ({
  type, kind, payloadVersion, responseVersion, payloadHash, responseHash,
  payloadSchema: { type: 'object' }, responseSchema: kind === 'event' ? null : { type: 'object' },
  firstSeen: '2026-12-01T00:00:00Z', lastSeen, services: ['orders-service'],
});

test('history_section_is_separate_from_live_rows', () => {
  const history = [
    version('orders.PlaceOrder', 'command', 2, 1, 'p2', 'r1', '2026-12-27T00:00:00Z'),
    version('orders.PlaceOrder', 'command', 1, 1, 'p1', 'r1', '2026-12-20T00:00:00Z'),
    version('orders.OrderPlaced', 'event', 1, 0, 'e1', null, '2026-12-27T00:00:00Z'),
    version('orders.OrderShipped', 'event', 1, 0, 's1', null, '2026-11-01T00:00:00Z'),
  ];
  const rows = historyRows(history, live);
  // What is live stays in the live rows; the history lists only what is not live now.
  assert.deepEqual(rows.map((r) => `${r.type}@${r.payloadVersion}.${r.responseVersion}`),
    ['orders.PlaceOrder@1.1', 'orders.OrderShipped@1.0']);
  assert.ok(rows.every((r) => r.key.startsWith('h:')), 'history keys never collide with live ones');
  // A live key with other documents than a recorded version is history too (a recorded version
  // whose content changed under the same numbers).
  const changed = historyRows([version('orders.PlaceOrder', 'command', 2, 1, 'old', 'r1', '2026-12-01T00:00:00Z')], live);
  assert.equal(changed.length, 1);
  assert.deepEqual(historyRows([], live), []);
  assert.deepEqual(historyRows(undefined, live), []);
});

test('versions_to_compare_take_the_live_and_recorded_versions_of_one_line', () => {
  const history = [
    version('orders.PlaceOrder', 'command', 1, 1, 'p1', 'r1', '2026-12-20T00:00:00Z'),
    version('orders.PlaceOrder', 'query', 1, 1, 'q1', 'r1', '2026-12-20T00:00:00Z'),
    version('billing.Charge', 'command', 1, 1, 'b1', 'r1', '2026-12-20T00:00:00Z'),
  ];
  const liveEntry = { ...live.entries[0], payloadSchema: { a: 1 }, responseSchema: { b: 1 } };
  const versions = versionsToCompare(history[0], historyRows(history, live), [liveEntry]);
  assert.deepEqual(versions.map((v) => v.label), [
    'payload v1, response v1 (recorded)',
    'payload v2, response v1 (live)',
  ]);
  assert.deepEqual(versions[1].schemas, [['Payload', { a: 1 }], ['Response', { b: 1 }]]);
  const event = version('orders.OrderShipped', 'event', 1, 0, 's1', null, '2026-11-01T00:00:00Z');
  const v2 = { type: 'orders.OrderShipped', version: 2, schema: { e: 2 } };
  const events = versionsToCompare(event, historyRows([event], live), [], [v2]);
  assert.deepEqual(events.map((v) => v.label), ['v1 (recorded)', 'v2 (live)']);
  assert.deepEqual(events[1].schemas, [['Event', { e: 2 }]]);
});

test('lost_banner_counts_unchecked_registrations', () => {
  assert.equal(lostBanner({ state: 'lost', uncheckedRegistrations: 3 }),
    'snodra-catalog is unreachable: 3 registrations were accepted unchecked');
  assert.equal(lostBanner({ state: 'lost', uncheckedRegistrations: 1 }),
    'snodra-catalog is unreachable: 1 registrations were accepted unchecked');
  assert.equal(lostBanner({ state: 'live', uncheckedRegistrations: 3 }), null);
  assert.equal(lostBanner({ state: 'absent', uncheckedRegistrations: 0 }), null);
  assert.equal(lostBanner(undefined), null);
});

test('lifecycle_and_verdict_never_rely_on_colour_alone', () => {
  assert.deepEqual(lifecycleSpec({ lifecycle: 'active' }), ['plain', 'active', 'Active']);
  const dep = lifecycleSpec({ lifecycle: 'deprecated', deprecationMessage: 'move to v2', retireAt: '2099-01-01T00:00:00.000Z' });
  assert.equal(dep[0], 'warn');
  assert.equal(dep[1], 'deprecated');
  assert.match(dep[2], /move to v2/);
  assert.match(dep[2], /retires at 2099-01-01T00:00:00.000Z/);
  assert.deepEqual(lifecycleSpec({ lifecycle: 'retired' }).slice(0, 2), ['crit', 'retired']);
  assert.deepEqual(lifecycleSpec({}).slice(0, 2), ['plain', 'active']);

  assert.equal(verdictSpec(null), null);
  assert.deepEqual(verdictSpec({ verdict: 'compatible', reasons: [], checkedAt: '2026-12-27T00:00:00.000Z' }).slice(0, 2), ['good', 'compatible']);
  const bad = verdictSpec({ verdict: 'incompatible', reasons: ['payload: /id removed'], checkedAt: null });
  assert.deepEqual(bad.slice(0, 2), ['crit', 'incompatible']);
  assert.match(bad[2], /payload: \/id removed/);
  assert.deepEqual(verdictSpec({ verdict: 'cannot-prove', reasons: [] }).slice(0, 2), ['warn', 'cannot prove']);
  assert.deepEqual(verdictSpec({ verdict: 'unchecked', reasons: [] }).slice(0, 2), ['plain', 'unchecked']);
});

test('a_contract_ref_and_an_audit_subject_read_as_the_hub_names_them', () => {
  assert.deepEqual(contractRef({ type: 't.A', kind: 'query', payloadVersion: 2, responseVersion: 3 }),
    { type: 't.A', kind: 'query', payloadVersion: 2, responseVersion: 3 });
  assert.deepEqual(contractRef({ type: 't.E', version: 4 }),
    { type: 't.E', kind: 'event', payloadVersion: 4, responseVersion: 0 });
  assert.equal(auditSubject({ type: 't.A', kind: 'command', payloadVersion: 1, responseVersion: 2 }), 't.A (payload 1, response 2)');
  assert.equal(auditSubject({ type: 't.E', kind: 'event', payloadVersion: 1, responseVersion: 0 }), 'event t.E (payload 1)');
  assert.equal(auditSubject({ type: 't.A' }), 't.A');
  assert.equal(auditSubject(null), '');
  assert.deepEqual(POLICIES, ['BACKWARD', 'BACKWARD_TRANSITIVE', 'FORWARD', 'FORWARD_TRANSITIVE', 'FULL', 'FULL_TRANSITIVE', 'NONE']);
});
