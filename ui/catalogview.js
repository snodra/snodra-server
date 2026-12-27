// Pure helpers of the Catalogue page (no DOM): which recorded versions belong to the history
// section, what to compare a historical version with, and the text of the lifecycle, the last
// check, the lost banner and the audit subjects. Tested by catalogview.test.mjs.

/** The compatibility policies the snodra-catalog add-on knows, as it writes them. */
export const POLICIES = ['BACKWARD', 'BACKWARD_TRANSITIVE', 'FORWARD', 'FORWARD_TRANSITIVE', 'FULL', 'FULL_TRANSITIVE', 'NONE'];

const liveKey = (type, kind, pv, rv) => `${kind === 'event' ? 'e' : 'c'}:${type}@${pv}.${rv}`;

/** The live documents by contract: `{ key → [payloadHash, responseHash] }`. */
function liveDocuments(live) {
  const docs = new Map();
  for (const e of live?.entries || []) {
    docs.set(liveKey(e.type, e.kind, e.payloadVersion, e.responseVersion), [e.payloadHash, e.responseHash]);
  }
  for (const e of live?.events || []) docs.set(liveKey(e.type, 'event', e.version, 0), [e.hash, null]);
  return docs;
}

/**
 * The recorded versions (the add-on's `History`) that the history section lists: every one that is
 * not live on this hub now with the same documents. A live contract stays in the live rows only.
 * Each row gets a `key` of its own (`h:…`), so it never collides with a live row's.
 */
export function historyRows(versions, live) {
  const docs = liveDocuments(live);
  return (versions || [])
    .filter((v) => {
      const now = docs.get(liveKey(v.type, v.kind, v.payloadVersion, v.responseVersion));
      return !now || now[0] !== v.payloadHash || (v.kind !== 'event' && now[1] !== (v.responseHash ?? null));
    })
    .map((v) => ({
      ...v,
      key: `h:${v.kind}:${encodeURIComponent(v.type)}@${v.payloadVersion}.${v.responseVersion}:${(v.payloadHash || '').slice(0, 12)}`,
    }));
}

const label = (v) => (v.kind === 'event'
  ? `v${v.payloadVersion}`
  : `payload v${v.payloadVersion}, response v${v.responseVersion}`);

const recordedSchemas = (v) => (v.kind === 'event'
  ? [['Event', v.payloadSchema]]
  : [['Payload', v.payloadSchema], ['Response', v.responseSchema]]);

/**
 * What a historical version `row` compares with: the recorded versions of its type and kind (from
 * `rows`, the history section) and the live ones (`entries`, `events`), in version order, as
 * `{ key, label, schemas }` for the page's comparison panel.
 */
export function versionsToCompare(row, rows, entries = [], events = []) {
  const recorded = rows
    .filter((r) => r.type === row.type && r.kind === row.kind)
    .map((r) => ({ key: r.key, order: [r.payloadVersion, r.responseVersion, 0], label: `${label(r)} (recorded)`, schemas: recordedSchemas(r) }));
  const current = row.kind === 'event'
    ? events.filter((e) => e.type === row.type).map((e) => ({
      key: liveKey(e.type, 'event', e.version, 0), order: [e.version, 0, 1], label: `v${e.version} (live)`, schemas: [['Event', e.schema]],
    }))
    : entries.filter((e) => e.type === row.type && e.kind === row.kind).map((e) => ({
      key: liveKey(e.type, e.kind, e.payloadVersion, e.responseVersion),
      order: [e.payloadVersion, e.responseVersion, 1],
      label: `payload v${e.payloadVersion}, response v${e.responseVersion} (live)`,
      schemas: [['Payload', e.payloadSchema], ['Response', e.responseSchema]],
    }));
  return [...recorded, ...current]
    .sort((a, b) => a.order[0] - b.order[0] || a.order[1] - b.order[1] || a.order[2] - b.order[2])
    .map(({ key, label: l, schemas }) => ({ key, label: l, schemas }));
}

/** The banner while the add-on is lost, or null. */
export function lostBanner(addon) {
  if (addon?.state !== 'lost') return null;
  return `snodra-catalog is unreachable: ${addon.uncheckedRegistrations ?? 0} registrations were accepted unchecked`;
}

/** `[badge level, label, title]` of a contract's lifecycle. */
export function lifecycleSpec(e) {
  const state = e?.lifecycle || 'active';
  const parts = [];
  if (e?.deprecationMessage) parts.push(e.deprecationMessage);
  if (e?.retireAt) parts.push(`retires at ${e.retireAt}`);
  if (state === 'deprecated') return ['warn', 'deprecated', parts.join('; ') || 'Deprecated'];
  if (state === 'retired') return ['crit', 'retired', parts.concat('new registrations are refused; still routed').join('; ')];
  return ['plain', 'active', 'Active'];
}

const VERDICTS = {
  compatible: ['good', 'compatible'],
  new: ['good', 'new'],
  incompatible: ['crit', 'incompatible'],
  'content-changed': ['crit', 'content changed'],
  'cannot-prove': ['warn', 'cannot prove'],
  unchecked: ['plain', 'unchecked'],
};

/** `[badge level, label, title]` of a contract's last check, or null when it was never checked here. */
export function verdictSpec(check) {
  if (!check) return null;
  const [level, text] = VERDICTS[check.verdict] || ['plain', String(check.verdict)];
  const reasons = (check.reasons || []).join('; ');
  const when = check.checkedAt ? `checked ${check.checkedAt}` : 'accepted without a check';
  return [level, text, reasons ? `${when}: ${reasons}` : when];
}

/** The add-on's `ContractRef` of a live entry or event. */
export function contractRef(e) {
  if (e.kind === undefined || e.version !== undefined) {
    return { type: e.type, kind: 'event', payloadVersion: e.version, responseVersion: 0 };
  }
  return { type: e.type, kind: e.kind, payloadVersion: e.payloadVersion, responseVersion: e.responseVersion };
}

/** An audit entry's subject as the hub's messages name it. */
export function auditSubject(s) {
  if (!s || typeof s !== 'object' || typeof s.type !== 'string') return '';
  if (s.kind === 'event') return `event ${s.type} (payload ${s.payloadVersion})`;
  if (s.payloadVersion !== undefined) return `${s.type} (payload ${s.payloadVersion}, response ${s.responseVersion})`;
  return s.type;
}
