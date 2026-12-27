// The schema catalogue: every command, query and event contract the connected services declared,
// with their JSON Schemas, hashes, usage, lifecycle and last compatibility check. A row opens to
// the formatted schemas, and a type with two or more versions compares them. With the
// snodra-catalog add-on the page also shows the recorded versions that are no longer live (the
// history, collapsed and apart from the live rows), the audit, and, with a write credential, the
// policy and lifecycle actions.

import * as controls from '../controls.js';
import {
  POLICIES, auditSubject, contractRef, historyRows, lifecycleSpec, lostBanner, verdictSpec, versionsToCompare,
} from '../catalogview.js';
import { MAX_ROWS, badge, capNote, fill, h, keepScroll, num, row, selectionIn, table } from '../dom.js';
import * as fmt from '../format.js';
import { diffSchemas } from '../schemadiff.js';

const SHORT_HASH = 12;

const shortHash = (hash) => (hash || '').slice(0, SHORT_HASH);

const entryKey = (e) => `c:${encodeURIComponent(e.type)}@${e.payloadVersion}.${e.responseVersion}`;
const eventKey = (e) => `e:${encodeURIComponent(e.type)}@${e.version}`;

function services(list) {
  return list.length ? list.join(', ') : { class: 'dim', content: 'none' };
}

function count(list) {
  return num(fmt.int(list.length), list.join(', '));
}

/** One schema: a heading with its short hash, and the document as text. */
function schemaBlock(label, schema, hash) {
  return h('div', { class: 'schema' },
    h('div', { class: 'schema-head' },
      h('strong', null, label),
      ' ',
      h('code', { class: 'mono', title: hash || null }, shortHash(hash) || 'no hash')),
    schema === null || schema === undefined
      ? h('p', { class: 'dim' }, 'The stored schema could not be read.')
      : h('pre', { class: 'payload' }, JSON.stringify(schema, null, 2)));
}

/** `type (payload N, response M)`, or `event type (payload N)`, as the hub's messages name it. */
const conflictName = (c) => (c.kind === 'event'
  ? `event ${c.type} (payload ${c.payloadVersion})`
  : `${c.type} (payload ${c.payloadVersion}, response ${c.responseVersion})`);

/** Requests routed to a contract, with when the last one was. */
function usage(e) {
  const at = e.lastRoutedAt ? Date.parse(e.lastRoutedAt) : NaN;
  return num(fmt.count(e.requestsRouted ?? 0),
    Number.isNaN(at) ? 'Never routed by this hub' : `last ${fmt.time(at)}`);
}

/** A contract's lifecycle, from the hub's cache of the add-on's; active without the add-on. */
function lifecycle(e, addonState) {
  if (addonState === 'absent' && (e.lifecycle || 'active') === 'active') {
    return badge('plain', 'active', 'deprecation needs snodra-catalog');
  }
  const [level, text, title] = lifecycleSpec(e);
  return badge(level, text, title);
}

/** What a recorded version waits for: an admin's Accept of its breaking verdict or conflict. */
function pendingBadge(v) {
  if (v.conflicted) return badge('crit', 'conflict', 'Another content was recorded for one of its document versions: accept it to clear');
  if (v.pending === 'incompatible' || v.pending === 'content-changed') {
    return badge('crit', v.pending, 'Recorded with this verdict and not accepted: new registrations of it are checked against it');
  }
  if (v.pending === 'unchecked') return badge('warn', 'unchecked', 'Recorded without a check: compared with the lower versions at every check');
  return { class: 'dim', content: '—' };
}

/** The add-on's last compatibility check of a contract on this hub. */
function lastCheck(e) {
  const spec = verdictSpec(e.lastCheck);
  return spec ? badge(...spec) : { class: 'dim', content: '—', title: 'Not checked by this hub' };
}

const ADDON_ABSENT = 'History, compatibility policies, deprecation and the audit need the snodra-catalog add-on.';

const ACTIONS_HELP = 'Policy and lifecycle actions need the write token (SNODRA_SERVER_DASHBOARD_WRITE_TOKEN) or an ACL credential with catalog-admin = true. '
  + 'It is kept in this tab only and sent as an Authorization header to this hub, which forwards the action to snodra-catalog naming the token\'s service (or write-token) as its actor.';

/** Rows of a history or audit page the hub asks for. */
const PAGE = 200;

/** Why a read of the add-on failed, as a line. */
const readFailure = (error) => (error.status === 503
  ? 'snodra-catalog is not connected: the history and the audit come from it.'
  : `Could not read it (${error.message}).`);

const CHANGE = {
  added: ['+', 'added'],
  removed: ['\u2212', 'removed'],
  changed: ['~', 'changed'],
  'not-compared': ['?', 'not compared'],
};

/** One schema diff as lines: a sign and a word for the change (never colour alone), the path, the detail. */
function diffBlock(label, before, after) {
  const lines = diffSchemas(before, after);
  return h('div', { class: 'schema' },
    h('div', { class: 'schema-head' }, h('strong', null, label)),
    lines.length
      ? h('ul', { class: 'diff' }, lines.map((d) => {
        const [sign, word] = CHANGE[d.change] || ['?', d.change];
        return h('li', { class: ['diff-line', d.change] },
          h('span', { class: 'diff-sign', 'aria-hidden': 'true' }, sign),
          h('span', { class: 'diff-change' }, word),
          h('code', { class: 'mono' }, d.path || '/'),
          h('span', null, d.detail));
      }))
      : h('p', { class: 'dim' }, 'No differences.'));
}

/** A schema checked in by the service instead of generated from its message type. */
const overrideBadge = () => badge('plain', 'override',
  'The service declared a checked-in schema instead of one generated from the message type');

export default {
  id: 'catalog',
  title: 'Catalogue',
  live: true,
  load: (ctx) => ctx.api.get('catalog'),

  mount(root, ctx) {
    let query = ctx.params.get('q') || '';
    const open = new Set((ctx.params.get('open') || '').split(',').filter(Boolean));
    let tab = ctx.params.get('tab') === 'audit' ? 'audit' : 'contracts';
    let showHistory = ctx.params.get('history') === '1';
    let last = null;
    // The add-on's pages, read on demand (they are not live): `null` until read.
    let history = null;
    let historyError = null;
    let historyNext = null;
    let audit = null;
    let auditError = null;
    let auditNext = null;
    let busy = false;
    // A page of the history or the audit is being read: a second press waits for it.
    let readingHistory = false;
    let readingAudit = false;

    const search = h('input', {
      type: 'search', value: query, placeholder: 'Filter by type or service',
      'aria-label': 'Filter contracts',
    });
    const meta = h('span', { class: 'meta' });
    const contracts = h('div');
    const events = h('div');
    const off = h('div');
    const conflicts = h('div');
    const addon = h('p', { class: 'addon-note', hidden: true }, ADDON_ABSENT);
    const lost = h('p', { class: 'addon-lost', role: 'status', hidden: true });
    const status = controls.statusLine();
    const tabs = h('div', { class: 'subtabs', role: 'tablist', 'aria-label': 'Catalogue views', hidden: true });
    const historyBody = h('div');
    const auditBody = h('div');
    const policiesBody = h('div');
    // The two versions each open comparison shows, by row key: { from, to } version keys.
    const picks = new Map();
    // True from a press on a version picker until its change or blur: a refresh would close it.
    let picking = false;
    const controlsRow = h('div', { class: 'controls' }, search);
    const contractsCard = h('section', { class: 'card', 'aria-label': 'Contracts' },
      h('div', { class: 'card-head' }, h('h2', null, 'Contracts'),
        h('span', { class: 'meta' }, 'Commands and queries the connected services declared')),
      contracts);
    const eventsCard = h('section', { class: 'card', 'aria-label': 'Events' },
      h('div', { class: 'card-head' }, h('h2', null, 'Events'),
        h('span', { class: 'meta' }, 'Event types the connected services consume')),
      events);
    const historyToggle = h('button', {
      type: 'button', class: 'disclose', 'aria-expanded': 'false', 'aria-controls': 'catalog-history',
      on: { click: () => setHistory(!showHistory) },
    }, 'History');
    const historyCard = h('section', { class: 'card history', 'aria-label': 'History', hidden: true },
      h('div', { class: 'card-head' }, h('h2', null, historyToggle),
        h('span', { class: 'meta' }, 'Recorded versions no longer live on this hub, from snodra-catalog')),
      h('div', { id: 'catalog-history' }, historyBody));
    const policiesCard = h('section', { class: 'card', 'aria-label': 'Compatibility policies', hidden: true },
      h('div', { class: 'card-head' }, h('h2', null, 'Compatibility policies'),
        h('span', { class: 'meta' }, 'Types with a policy of their own; the others follow SNODRA_CATALOG_DEFAULT_POLICY')),
      policiesBody);
    const conflictsCard = h('section', { class: 'card', 'aria-label': 'Recent conflicts', hidden: true },
      h('div', { class: 'card-head' }, h('h2', null, 'Recent conflicts'),
        h('span', { class: 'meta' }, 'Registrations refused because a live contract has a different schema; a changed schema needs a new version')),
      conflicts);
    const auditCard = h('section', { class: 'card', 'aria-label': 'Audit', hidden: true },
      h('div', { class: 'card-head' }, h('h2', null, 'Audit'),
        h('span', { class: 'meta' }, 'What snodra-catalog recorded: registrations, policy and lifecycle changes, newest first')),
      auditBody);
    const tokenCard = h('div', { hidden: true }, controls.writeTokenCard(() => draw(true), ACTIONS_HELP));
    const contractsView = h('div', null, conflictsCard, controlsRow, contractsCard, eventsCard, historyCard, policiesCard);
    root.append(
      h('div', { class: 'card-head' }, h('h1', null, 'Catalogue'), meta),
      off, addon, lost, tabs, status.el, contractsView, auditCard, tokenCard);

    const comparing = new Set((ctx.params.get('compare') || '').split(',').filter(Boolean));

    const toggle = (key) => {
      if (open.has(key)) open.delete(key);
      else open.add(key);
      ctx.setParams({ open: [...open].join(',') || null });
      draw(true);
    };

    const toggleCompare = (key) => {
      if (comparing.has(key)) comparing.delete(key);
      else comparing.add(key);
      ctx.setParams({ compare: [...comparing].join(',') || null });
      draw(true);
    };

    /** Reads the next page of the history (or the first, with `again`). */
    const loadHistory = async (again) => {
      if (readingHistory) return;
      readingHistory = true;
      if (!again) draw(true);
      const after = again ? null : historyNext;
      try {
        const page = await ctx.api.get(`catalog/history?limit=${PAGE}${after ? `&after=${encodeURIComponent(after)}` : ''}`);
        history = again ? page.versions || [] : [...(history || []), ...(page.versions || [])];
        historyNext = page.next || null;
        historyError = null;
      } catch (error) {
        historyError = readFailure(error);
      } finally {
        readingHistory = false;
      }
      draw(true);
    };

    const loadAudit = async (again) => {
      if (readingAudit) return;
      readingAudit = true;
      if (!again) draw(true);
      const before = again ? null : auditNext;
      try {
        const page = await ctx.api.get(`catalog/audit?limit=${PAGE}${before ? `&before=${before}` : ''}`);
        audit = again ? page.entries || [] : [...(audit || []), ...(page.entries || [])];
        auditNext = page.next ?? null;
        auditError = null;
      } catch (error) {
        auditError = readFailure(error);
      } finally {
        readingAudit = false;
      }
      draw(true);
    };

    const setHistory = (shown) => {
      showHistory = shown;
      ctx.setParams({ history: shown ? '1' : null });
      if (shown && history === null) loadHistory(true);
      draw(true);
    };

    const setTab = (name) => {
      tab = name;
      ctx.setParams({ tab: name === 'audit' ? 'audit' : null });
      if (name === 'audit') loadAudit(true);
      draw(true);
    };

    /** Runs a catalogue action after its confirmation, then reads the catalogue again. */
    const act = async ({ title, lines, extra, confirm, path, method = 'POST', body, done }) => {
      if (busy) return;
      const confirmed = await controls.confirmDialog({ title, lines, extra, confirm });
      if (!confirmed) return;
      const payload = typeof body === 'function' ? body() : body;
      if (typeof payload === 'string') {
        status.show(payload, true);
        return;
      }
      busy = true;
      status.show(`${confirm}...`, false);
      try {
        const result = await controls.run(status, method, path, payload, () => done);
        if (result && !result.ok && result.status === 503) {
          status.show('snodra-catalog is not connected: try again once it is back.', true);
        }
      } finally {
        busy = false;
        if (audit !== null) loadAudit(true);
        ctx.refresh();
      }
    };

    const deprecate = (e, name) => {
      const message = h('textarea', { rows: '2', 'aria-label': 'Deprecation message', placeholder: 'What to use instead', spellcheck: 'true' });
      const date = h('input', { type: 'datetime-local', step: '1', 'aria-label': 'Retire at (optional)' });
      act({
        title: `Deprecate ${name}?`,
        lines: [
          'Instances that register or call it are told with a deprecation notice; it keeps routing.',
          'With a retirement date, new registrations are refused from that date on, on every hub; instances serving it keep serving.',
        ],
        extra: h('div', { class: 'catalog-form' },
          h('label', null, 'Message', message),
          h('label', null, 'Retire at (your local time, optional)', date)),
        confirm: 'Deprecate',
        path: 'catalog/lifecycle/deprecate',
        body: () => {
          if (!message.value.trim()) return 'A deprecation needs a message.';
          let retireAt;
          if (date.value) {
            const at = new Date(date.value);
            if (Number.isNaN(at.getTime())) return 'The retirement date is not a date.';
            retireAt = at.toISOString();
          }
          return { contract: contractRef(e), message: message.value.trim(), ...(retireAt ? { retireAt } : {}) };
        },
        done: `Deprecated ${name}.`,
      });
    };

    const undeprecate = (e, name) => act({
      title: `Undeprecate ${name}?`,
      lines: ['It becomes active again: no more deprecation notices, and no retirement date.'],
      confirm: 'Undeprecate',
      path: 'catalog/lifecycle/undeprecate',
      body: { contract: contractRef(e) },
      done: `${name} is active again.`,
    });

    const retire = (e, name) => act({
      title: `Retire ${name} now?`,
      lines: [
        'New registrations of it are refused on every hub within one refresh.',
        'Instances serving it now keep serving and requests still route to them; it is gone once they stop.',
      ],
      confirm: 'Retire',
      path: 'catalog/lifecycle/retire',
      body: { contract: contractRef(e) },
      done: `Retired ${name}.`,
    });

    const accept = (e, name) => act({
      title: `Accept ${name}?`,
      lines: [
        `snodra-catalog found it ${e.lastCheck?.verdict || 'breaking'}; until it is accepted, every new registration of these documents is checked against that verdict (refused under enforcement refuse).`,
        'Accepting makes these documents the accepted version: they answer compatible from now on, on every hub. Callers and consumers of the older versions are not checked again.',
      ],
      confirm: 'Accept',
      path: 'catalog/lifecycle/accept',
      body: { contract: contractRef(e) },
      done: `Accepted ${name}.`,
    });

    const setPolicy = (type, current) => {
      const select = h('select', { 'aria-label': 'Policy' },
        POLICIES.map((p) => h('option', { value: p, selected: p === current ? true : null }, p)));
      act({
        title: `Compatibility policy of ${type}`,
        lines: ['New versions of every contract of this type are checked against it from now on; versions already recorded stay.'],
        extra: h('div', { class: 'catalog-form' }, h('label', null, 'Policy', select)),
        confirm: 'Set the policy',
        method: 'PUT',
        path: `catalog/policies/${encodeURIComponent(type)}`,
        body: () => ({ policy: select.value }),
        done: `${type} now follows its new policy.`,
      });
    };

    /** The actions of one live row (a write credential is held and the add-on is live). */
    const actions = (e, name) => {
      const state = e.lifecycle || 'active';
      const policy = (last.addon?.policies || []).find((p) => p.type === e.type)?.policy;
      const breaking = ['incompatible', 'content-changed'].includes(e.lastCheck?.verdict);
      return h('td', { class: 'nowrap actions' },
        breaking ? h('button', { type: 'button', on: { click: () => accept(e, name) } }, 'Accept…') : null,
        breaking ? ' ' : null,
        state === 'active'
          ? h('button', { type: 'button', on: { click: () => deprecate(e, name) } }, 'Deprecate…')
          : h('button', { type: 'button', on: { click: () => undeprecate(e, name) } }, 'Undeprecate…'),
        ' ',
        state !== 'retired' ? h('button', { type: 'button', class: 'danger', on: { click: () => retire(e, name) } }, 'Retire…') : null,
        ' ',
        h('button', { type: 'button', on: { click: () => setPolicy(e.type, policy) } }, 'Policy…'));
    };

    /**
     * The comparison of two versions of one type: `versions` are `{ key, label, schemas }`
     * in version order, `schemas` a list of `[label, schema]`; `self` is the row's version.
     * Defaults to the version before this one (or after the first) against this one.
     */
    const comparePanel = (rowKey, versions, self) => {
      const at = versions.findIndex((v) => v.key === self);
      const fallback = { from: versions[at > 0 ? at - 1 : 1].key, to: self };
      const pick = picks.get(rowKey) || fallback;
      const byKey = (k, d) => versions.find((v) => v.key === k) || versions.find((v) => v.key === d);
      const from = byKey(pick.from, fallback.from);
      const to = byKey(pick.to, fallback.to);
      const choose = (side) => h('select', {
        'aria-label': side === 'from' ? 'Compare from' : 'Compare to',
        on: {
          pointerdown: () => { picking = true; },
          keydown: (ev) => { picking = ev.key !== 'Escape'; },
          blur: () => { picking = false; },
          change: (ev) => {
            picking = false;
            ev.target.blur();
            picks.set(rowKey, { from: from.key, to: to.key, [side]: ev.target.value });
            draw(true);
          },
        },
      }, versions.map((v) => h('option', {
        value: v.key, selected: v === (side === 'from' ? from : to) ? true : null,
      }, v.label)));
      return h('div', { class: 'compare' },
        h('div', { class: 'controls' },
          h('label', null, 'From', choose('from')),
          h('label', null, 'to', choose('to'))),
        from === to
          ? h('p', { class: 'dim' }, 'Pick two different versions.')
          : h('div', { class: 'schemas' }, from.schemas.map(([label, before], n) =>
            diffBlock(label, before, to.schemas[n]?.[1]))));
    };

    /** The table of one section; `items` are `{ key, cells, detail, versions?, actions? }`. */
    const section = (caption, headers, items, noun) => {
      const rows = [];
      items.slice(0, MAX_ROWS).forEach((item, n) => {
        const expanded = open.has(item.key);
        const compared = item.versions && comparing.has(item.key);
        const slug = caption.toLowerCase().replace(/[^a-z]+/g, '-');
        const id = `catalog-detail-${slug}-${n}`;
        const cmpId = `catalog-compare-${slug}-${n}`;
        const tr = row([
          [
            h('button', {
              type: 'button', class: 'disclose mono', 'aria-expanded': expanded ? 'true' : 'false', 'aria-controls': id,
              title: expanded ? 'Hide the schemas' : 'Show the schemas',
              on: { click: () => toggle(item.key) },
            }, item.type),
            item.override ? [' ', overrideBadge()] : null,
            item.versions ? [' ', h('button', {
              type: 'button', class: 'linkish compare-toggle', 'aria-expanded': compared ? 'true' : 'false', 'aria-controls': cmpId,
              title: `Compare the ${item.versions.length} versions of ${item.type}`,
              on: { click: () => toggleCompare(item.key) },
            }, 'Compare')] : null,
          ],
          ...item.cells,
        ]);
        if (item.actions) tr.append(item.actions);
        rows.push(tr);
        if (expanded) {
          rows.push(h('tr', { class: 'detail', id },
            h('td', { colspan: headers.length }, item.detail)));
        }
        if (compared) {
          rows.push(h('tr', { class: 'detail', id: cmpId },
            h('td', { colspan: headers.length }, comparePanel(item.key, item.versions, item.key))));
        }
      });
      return [
        h('div', { class: 'table-wrap', role: 'region', 'aria-label': caption, tabindex: 0 },
          h('table', { class: 'data catalog' },
            h('caption', { class: 'visually-hidden' }, caption),
            h('thead', null, h('tr', null, headers.map((th) => {
              const spec = typeof th === 'string' ? { label: th } : th;
              return h('th', { scope: 'col', class: spec.class, title: spec.title }, spec.label);
            }))),
            h('tbody', null, rows))),
        capNote(Math.min(items.length, MAX_ROWS), items.length, 'first', noun),
      ];
    };

    /** The refused registrations, newest first; the card stays hidden while there are none. */
    const renderConflicts = (list) => {
      conflictsCard.hidden = !list.length;
      if (!list.length) {
        fill(conflicts);
        return;
      }
      fill(conflicts, table('Recent conflicts', [
        'When', 'Contract', 'Refused', 'Live in',
      ], list.slice(0, MAX_ROWS).map((c) => [
        { class: 'mono', content: h('time', { datetime: new Date(c.atMs).toISOString() }, fmt.time(c.atMs)) },
        { class: 'mono', content: conflictName(c) },
        h('span', null, c.service, ' ', h('span', { class: 'dim mono' }, c.instance)),
        services(c.liveServices),
      ])));
    };

    /** The recorded versions no longer live here, collapsed until opened. */
    const renderHistory = (matches) => {
      historyToggle.setAttribute('aria-expanded', showHistory ? 'true' : 'false');
      historyToggle.title = showHistory ? 'Hide the history' : 'Show the recorded versions that are no longer live';
      if (!showHistory) {
        fill(historyBody);
        return;
      }
      if (historyError) {
        fill(historyBody, h('p', { class: 'empty' }, historyError),
          h('button', { type: 'button', on: { click: () => loadHistory(true) } }, 'Try again'));
        return;
      }
      if (history === null) {
        fill(historyBody, h('p', { class: 'empty' }, 'Reading the history...'));
        return;
      }
      const rows = historyRows(history, last).filter(matches);
      const more = historyNext
        ? h('button', { type: 'button', disabled: readingHistory, on: { click: () => loadHistory(false) } }, 'Read older versions')
        : null;
      if (!rows.length) {
        fill(historyBody, h('p', { class: 'empty' }, history.length
          ? 'Every recorded version read so far is live on this hub.'
          : 'snodra-catalog has recorded no version yet.'), more);
        return;
      }
      const all = historyRows(history, last);
      const headers = [
        'Type', 'Kind',
        { label: 'Payload', class: 'num', title: 'Payload version' },
        { label: 'Response', class: 'num', title: 'Response version (none for an event)' },
        'Services',
        { label: 'Verdict', title: 'A breaking verdict or a conflicting content recorded and not accepted yet' },
        { label: 'First seen', class: 'nowrap' },
        { label: 'Last seen', class: 'nowrap' },
      ];
      const when = (t) => {
        const at = Date.parse(t);
        return Number.isNaN(at) ? { class: 'dim', content: '—' } : { class: 'mono nowrap', content: h('time', { datetime: t }, fmt.time(at)) };
      };
      fill(historyBody, ...section('History', headers, rows.map((v) => {
        const versions = versionsToCompare(v, all, last.entries, last.events);
        return {
          key: v.key,
          type: v.type,
          versions: versions.length > 1 ? versions : null,
          cells: [
            badge('plain', v.kind, null),
            num(`v${v.payloadVersion}`),
            v.kind === 'event' ? { class: 'dim num', content: '—' } : num(`v${v.responseVersion}`),
            services(v.services || []),
            pendingBadge(v),
            when(v.firstSeen),
            when(v.lastSeen),
          ],
          detail: h('div', { class: 'schemas' },
            schemaBlock(v.kind === 'event' ? `Event v${v.payloadVersion}` : `Payload v${v.payloadVersion}`, v.payloadSchema, v.payloadHash),
            v.kind === 'event' ? null : schemaBlock(`Response v${v.responseVersion}`, v.responseSchema, v.responseHash)),
        };
      }), 'recorded versions'), more);
    };

    const renderPolicies = (writable) => {
      const list = last.addon?.policies || [];
      policiesCard.hidden = !list.length;
      const truncated = last.addon?.policiesTruncated
        ? h('p', { class: 'note' }, `Showing the first ${list.length} types with a policy of their own.`)
        : null;
      fill(policiesBody, truncated, list.length ? table('Compatibility policies',
        writable ? ['Type', 'Policy', 'Actions'] : ['Type', 'Policy'],
        list.slice(0, MAX_ROWS).map((p) => [
          { class: 'mono', content: p.type },
          { class: 'mono', content: p.policy },
          writable ? h('button', { type: 'button', on: { click: () => setPolicy(p.type, p.policy) } }, 'Change…') : null,
        ].filter((c) => c !== null))) : null);
    };

    const renderAudit = () => {
      if (auditError) {
        fill(auditBody, h('p', { class: 'empty' }, auditError),
          h('button', { type: 'button', on: { click: () => loadAudit(true) } }, 'Try again'));
        return;
      }
      if (audit === null) {
        fill(auditBody, h('p', { class: 'empty' }, 'Reading the audit...'));
        return;
      }
      if (!audit.length) {
        fill(auditBody, h('p', { class: 'empty' }, 'Nothing recorded yet.'));
        return;
      }
      const detail = (d) => {
        if (d === null || d === undefined || (typeof d === 'object' && !Object.keys(d).length)) return { class: 'dim', content: '—' };
        return { class: 'mono audit-detail', content: typeof d === 'string' ? d : JSON.stringify(d) };
      };
      fill(auditBody, table('Audit', ['When', 'Action', 'Subject', 'Actor', 'Hub', 'Detail'],
        audit.map((a) => {
          const at = Date.parse(a.at);
          return [
            { class: 'mono nowrap', content: Number.isNaN(at) ? a.at : h('time', { datetime: a.at }, fmt.time(at)) },
            badge('plain', a.action, null),
            { class: 'mono', content: auditSubject(a.subject) },
            a.actor ? { class: 'mono', content: a.actor } : { class: 'dim', content: '—' },
            a.hubId ? { class: 'mono', content: a.hubId } : { class: 'dim', content: '—' },
            detail(a.detail),
          ];
        })),
      auditNext !== null
        ? h('button', { type: 'button', disabled: readingAudit, on: { click: () => loadAudit(false) } }, 'Read older entries')
        : null);
    };

    const renderTabs = () => {
      const button = (name, text) => h('button', {
        type: 'button', role: 'tab', class: 'subtab',
        'aria-selected': tab === name ? 'true' : 'false',
        on: { click: () => setTab(name) },
      }, text);
      fill(tabs, button('contracts', 'Contracts'), button('audit', 'Audit'));
    };

    const render = () => {
      const enabled = last.enabled !== false;
      const state = last.addon?.state ?? 'absent';
      const present = enabled && state !== 'absent';
      renderConflicts(enabled ? last.conflicts || [] : []);
      fill(off, enabled ? null : h('p', { class: 'empty' },
        'The catalogue is off on this hub (SNODRA_SERVER_CATALOG=off).'));
      addon.hidden = !enabled || state !== 'absent';
      const banner = enabled ? lostBanner(last.addon) : null;
      lost.hidden = !banner;
      lost.textContent = banner || '';
      tabs.hidden = !present;
      if (!present && tab === 'audit') tab = 'contracts';
      if (present) renderTabs();
      const onAudit = present && tab === 'audit';
      contractsView.hidden = !enabled || onAudit;
      auditCard.hidden = !onAudit;
      historyCard.hidden = !present;
      // The actions show only where the hub takes them at all (a write token or a catalog-admin
      // ACL entry), to a tab holding a write credential, while the add-on can take them.
      const configured = present && last.addon?.catalogAdmin === true;
      const writable = configured && ctx.api.hasWriteToken() && state === 'live';
      tokenCard.hidden = !configured;
      if (!enabled) {
        meta.textContent = '';
        return;
      }
      if (onAudit) {
        meta.textContent = audit ? `${audit.length} audit entries read` : '';
        renderAudit();
        return;
      }
      const q = query.trim().toLowerCase();
      const matches = (e) => !q || [e.type, ...(e.services || [])].some((s) => s.toLowerCase().includes(q));
      const entries = last.entries.filter(matches);
      const evs = last.events.filter(matches);
      // The live versions of each type, for Compare; only types with two or more get one.
      const versionsOf = (list, key, label, schemas) => {
        const by = new Map();
        for (const e of list) {
          if (!by.has(e.type)) by.set(e.type, []);
          by.get(e.type).push({ key: key(e), label: label(e), schemas: schemas(e) });
        }
        return (e) => (by.get(e.type).length > 1 ? by.get(e.type) : null);
      };
      const contractVersions = versionsOf(last.entries, entryKey,
        (e) => `payload v${e.payloadVersion}, response v${e.responseVersion}`,
        (e) => [['Payload', e.payloadSchema], ['Response', e.responseSchema]]);
      const eventVersions = versionsOf(last.events, eventKey, (e) => `v${e.version}`, (e) => [['Event', e.schema]]);
      meta.textContent = `${entries.length} of ${last.entries.length} contracts, ${evs.length} of ${last.events.length} events`;
      const actionHeader = writable ? [{ label: 'Actions', title: 'Policy and lifecycle, through snodra-catalog' }] : [];

      if (!last.entries.length) {
        fill(contracts, h('p', { class: 'empty' }, 'No live contracts. Services publish their contracts when they register.'));
      } else if (!entries.length) {
        fill(contracts, h('p', { class: 'empty' }, 'Nothing matches the filter.'));
      } else {
        const headers = [
          'Type', 'Kind',
          { label: 'Payload', class: 'num', title: 'Payload version' },
          { label: 'Response', class: 'num', title: 'Response version' },
          'Services',
          { label: 'Instances', class: 'num', title: 'Live instances that declared the contract' },
          { label: 'Usage', class: 'num', title: 'Requests this hub routed to the contract since it became live here' },
          'Lifecycle',
          { label: 'Last check', title: "snodra-catalog's last compatibility check of the contract on this hub" },
          ...actionHeader,
        ];
        fill(contracts, ...section('Contracts', headers, entries.map((e) => ({
          key: entryKey(e),
          type: e.type,
          override: e.schemaOverride,
          versions: contractVersions(e),
          cells: [
            badge('plain', e.kind, e.kind === 'query' ? 'Query' : 'Command'),
            num(`v${e.payloadVersion}`),
            num(`v${e.responseVersion}`),
            services(e.services),
            count(e.instances),
            usage(e),
            lifecycle(e, state),
            lastCheck(e),
          ],
          actions: writable ? actions(e, `${e.type} (payload ${e.payloadVersion}, response ${e.responseVersion})`) : null,
          detail: h('div', { class: 'schemas' },
            schemaBlock(`Payload v${e.payloadVersion}`, e.payloadSchema, e.payloadHash),
            schemaBlock(`Response v${e.responseVersion}`, e.responseSchema, e.responseHash)),
        })), 'contracts'));
      }

      if (!last.events.length) {
        fill(events, h('p', { class: 'empty' }, 'No live events. Services publish the events they consume when they register.'));
      } else if (!evs.length) {
        fill(events, h('p', { class: 'empty' }, 'Nothing matches the filter.'));
      } else {
        const headers = [
          'Type',
          { label: 'Version', class: 'num' },
          'Consuming services',
          { label: 'Instances', class: 'num', title: 'Live instances that declared the event' },
          'Lifecycle',
          { label: 'Last check', title: "snodra-catalog's last compatibility check of the event on this hub" },
          ...actionHeader,
        ];
        fill(events, ...section('Events', headers, evs.map((e) => ({
          key: eventKey(e),
          type: e.type,
          override: e.schemaOverride,
          versions: eventVersions(e),
          cells: [
            num(`v${e.version}`),
            services(e.services),
            count(e.instances),
            lifecycle(e, state),
            lastCheck(e),
          ],
          actions: writable ? actions(e, `event ${e.type} (payload ${e.version})`) : null,
          detail: h('div', { class: 'schemas' }, schemaBlock(`Event v${e.version}`, e.schema, e.hash)),
        })), 'events'));
      }
      if (present) {
        renderHistory(matches);
        renderPolicies(writable);
      }
    };

    const draw = (force = false) => {
      // A live refresh waits while the reader selects text or is choosing in a version picker.
      if (!last || (!force && (selectionIn(contracts) || selectionIn(events) || selectionIn(historyBody)
        || selectionIn(auditBody) || picking))) return;
      keepScroll(root, render);
    };

    search.addEventListener('input', () => {
      query = search.value;
      ctx.setParams({ q: query });
      draw(true);
    });

    let started = false;
    return {
      update(catalog) {
        last = catalog;
        // The add-on's pages are read once it is there, when the URL asks for them.
        if (!started && catalog.enabled !== false && catalog.addon?.state && catalog.addon.state !== 'absent') {
          started = true;
          if (showHistory) loadHistory(true);
          if (tab === 'audit') loadAudit(true);
        }
        draw();
      },
    };
  },
};
