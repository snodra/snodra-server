// The live schema catalogue: every command, query and event contract the connected services
// declared, with their JSON Schemas, hashes and usage. Read-only; a row opens to the formatted
// schemas, and a type with two or more live versions compares them.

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

/** Every contract is active until the snodra-catalog add-on can deprecate it. */
const lifecycle = () => badge('plain', 'active', 'deprecation needs snodra-catalog');

const ADDON_ABSENT = 'History, compatibility policies, deprecation and the audit need the snodra-catalog add-on.';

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
    let last = null;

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
    // The two versions each open comparison shows, by row key: { from, to } version keys.
    const picks = new Map();
    // True from a press on a version picker until its change or blur: a refresh would close it.
    let picking = false;
    const controls = h('div', { class: 'controls' }, search);
    const contractsCard = h('section', { class: 'card', 'aria-label': 'Contracts' },
      h('div', { class: 'card-head' }, h('h2', null, 'Contracts'),
        h('span', { class: 'meta' }, 'Commands and queries the connected services declared')),
      contracts);
    const eventsCard = h('section', { class: 'card', 'aria-label': 'Events' },
      h('div', { class: 'card-head' }, h('h2', null, 'Events'),
        h('span', { class: 'meta' }, 'Event types the connected services consume')),
      events);
    const conflictsCard = h('section', { class: 'card', 'aria-label': 'Recent conflicts', hidden: true },
      h('div', { class: 'card-head' }, h('h2', null, 'Recent conflicts'),
        h('span', { class: 'meta' }, 'Registrations refused because a live contract has a different schema; a changed schema needs a new version')),
      conflicts);
    root.append(
      h('div', { class: 'card-head' }, h('h1', null, 'Catalogue'), meta),
      off, addon, conflictsCard, controls, contractsCard, eventsCard);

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

    /**
     * The comparison of two live versions of one type: `versions` are `{ key, label, schemas }`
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

    /** The table of one section; `items` are `{ key, cells, detail }`. */
    const section = (caption, headers, items, noun) => {
      const rows = [];
      items.slice(0, MAX_ROWS).forEach((item, n) => {
        const expanded = open.has(item.key);
        const compared = item.versions && comparing.has(item.key);
        const id = `catalog-detail-${caption.toLowerCase()}-${n}`;
        const cmpId = `catalog-compare-${caption.toLowerCase()}-${n}`;
        rows.push(row([
          [
            h('button', {
              type: 'button', class: 'disclose mono', 'aria-expanded': expanded ? 'true' : 'false', 'aria-controls': id,
              title: expanded ? 'Hide the schemas' : 'Show the schemas',
              on: { click: () => toggle(item.key) },
            }, item.type),
            item.override ? [' ', overrideBadge()] : null,
            item.versions ? [' ', h('button', {
              type: 'button', class: 'linkish compare-toggle', 'aria-expanded': compared ? 'true' : 'false', 'aria-controls': cmpId,
              title: `Compare the ${item.versions.length} live versions of ${item.type}`,
              on: { click: () => toggleCompare(item.key) },
            }, 'Compare')] : null,
          ],
          ...item.cells,
        ]));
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

    const render = () => {
      const enabled = last.enabled !== false;
      renderConflicts(enabled ? last.conflicts || [] : []);
      fill(off, enabled ? null : h('p', { class: 'empty' },
        'The catalogue is off on this hub (SNODRA_SERVER_CATALOG=off).'));
      addon.hidden = !enabled || (last.addon?.state ?? 'absent') !== 'absent';
      controls.hidden = !enabled;
      contractsCard.hidden = !enabled;
      eventsCard.hidden = !enabled;
      if (!enabled) {
        meta.textContent = '';
        return;
      }
      const q = query.trim().toLowerCase();
      const matches = (e) => !q || [e.type, ...e.services].some((s) => s.toLowerCase().includes(q));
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
            lifecycle(),
          ],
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
            lifecycle(),
          ],
          detail: h('div', { class: 'schemas' }, schemaBlock(`Event v${e.version}`, e.schema, e.hash)),
        })), 'events'));
      }
    };

    const draw = (force = false) => {
      // A live refresh waits while the reader selects text or is choosing in a version picker.
      if (!last || (!force && (selectionIn(contracts) || selectionIn(events) || picking))) return;
      keepScroll(root, render);
    };

    search.addEventListener('input', () => {
      query = search.value;
      ctx.setParams({ q: query });
      draw(true);
    });

    return {
      update(catalog) {
        last = catalog;
        draw();
      },
    };
  },
};
