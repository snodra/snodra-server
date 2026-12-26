// The differences between two JSON Schemas, for the Catalogue page's Compare control. It walks
// `properties`, `items` and `additionalProperties`, reads `required`, `type` and `enum` as sets
// and compares the plain constraint keywords by value. Everything else (`$ref`, `oneOf`, `allOf`,
// `$defs`, vendor keywords, a schema that is not an object) is reported as a "not compared" line
// when it differs, never followed and never an error. Pure: no DOM, tested by schemadiff.test.mjs.

/** Keywords compared by value: a difference is `changed`, one side only `added` or `removed`. */
const VALUE_KEYWORDS = new Set([
  '$schema', 'title', 'description', 'format', 'pattern', 'const', 'default',
  'minimum', 'maximum', 'exclusiveMinimum', 'exclusiveMaximum', 'multipleOf',
  'minLength', 'maxLength', 'minItems', 'maxItems', 'uniqueItems',
  'minProperties', 'maxProperties',
]);

/** The keywords walked or read as sets, in the order their lines are reported. */
const STRUCTURE = ['type', 'enum', 'properties', 'required', 'items', 'additionalProperties'];

const isObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);

/** JSON with sorted keys, so two equal documents read the same. */
function canonical(v) {
  if (Array.isArray(v)) return `[${v.map(canonical).join(',')}]`;
  if (isObject(v)) {
    return `{${Object.keys(v).sort().map((k) => `${JSON.stringify(k)}:${canonical(v[k])}`).join(',')}}`;
  }
  return JSON.stringify(v) ?? 'null';
}

/** Equal documents; a missing keyword (`undefined`) equals only another missing one, never `null`. */
const same = (a, b) => (a === undefined || b === undefined ? a === b : canonical(a) === canonical(b));

/** `o[key]` when `o` has it as its own member: never an inherited `constructor` or `toString`. */
const own = (o, key) => (Object.hasOwn(o, key) ? o[key] : undefined);
const show = (v) => canonical(v);

/** One JSON Pointer segment. */
const seg = (name) => `/${String(name).replace(/~/g, '~0').replace(/\//g, '~1')}`;

function notCompared(out, path, what) {
  out.push({ path, change: 'not-compared', detail: `${what}: not compared` });
}

/** A keyword compared by value. */
function value(out, path, kw, a, b) {
  if (a === undefined) out.push({ path, change: 'added', detail: `${kw} ${show(b)} added` });
  else if (b === undefined) out.push({ path, change: 'removed', detail: `${kw} ${show(a)} removed` });
  else out.push({ path, change: 'changed', detail: `${kw} ${show(a)} → ${show(b)}` });
}

function enumLine(out, path, a, b) {
  if (a === undefined || b === undefined) {
    value(out, path, 'enum', a, b);
    return;
  }
  if (!Array.isArray(a) || !Array.isArray(b)) {
    notCompared(out, path, 'enum is not a list');
    return;
  }
  const before = new Set(a.map(canonical));
  const after = new Set(b.map(canonical));
  const added = [...after].filter((v) => !before.has(v));
  const removed = [...before].filter((v) => !after.has(v));
  if (!added.length && !removed.length) return;
  const parts = [];
  if (added.length) parts.push(`added ${added.join(', ')}`);
  if (removed.length) parts.push(`removed ${removed.join(', ')}`);
  out.push({ path, change: 'changed', detail: `enum ${parts.join(', ')}` });
}

function typeLine(out, path, a, b) {
  const set = (t) => new Set((Array.isArray(t) ? t : [t]).map(canonical));
  if (a !== undefined && b !== undefined) {
    const x = set(a);
    const y = set(b);
    if (x.size === y.size && [...x].every((t) => y.has(t))) return;
  }
  value(out, path, 'type', a, b);
}

function properties(out, path, a, b) {
  const x = a === undefined ? {} : a;
  const y = b === undefined ? {} : b;
  if (!isObject(x) || !isObject(y)) {
    notCompared(out, path, 'properties is not an object');
    return;
  }
  for (const name of Object.keys(y)) {
    if (!Object.hasOwn(x, name)) out.push({ path: path + seg(name), change: 'added', detail: `property ${name} added` });
  }
  for (const name of Object.keys(x)) {
    if (!Object.hasOwn(y, name)) out.push({ path: path + seg(name), change: 'removed', detail: `property ${name} removed` });
  }
  for (const name of Object.keys(x)) {
    if (Object.hasOwn(y, name)) walk(out, path + seg(name), x[name], y[name]);
  }
}

function required(out, path, a, b) {
  const x = a === undefined ? [] : a;
  const y = b === undefined ? [] : b;
  if (!Array.isArray(x) || !Array.isArray(y)) {
    notCompared(out, path, 'required is not a list');
    return;
  }
  for (const name of y) {
    if (!x.includes(name)) out.push({ path: path + seg(name), change: 'added', detail: `${name} is now required` });
  }
  for (const name of x) {
    if (!y.includes(name)) out.push({ path: path + seg(name), change: 'removed', detail: `${name} is no longer required` });
  }
}

/** `items` or `additionalProperties`: a schema to walk, otherwise a value to compare. */
function subschema(out, path, kw, a, b) {
  if (isObject(a) && isObject(b)) walk(out, path, a, b);
  else if (a === undefined || b === undefined || (typeof a === 'boolean' && typeof b === 'boolean')) value(out, path, kw, a, b);
  else notCompared(out, path, `${kw} differs`);
}

function walk(out, path, a, b) {
  if (same(a, b)) return;
  if (!isObject(a) || !isObject(b)) {
    notCompared(out, path || '/', 'the schema is not an object');
    return;
  }
  for (const kw of STRUCTURE) {
    const x = own(a, kw);
    const y = own(b, kw);
    if (same(x, y)) continue;
    const at = path + seg(kw);
    if (kw === 'type') typeLine(out, at, x, y);
    else if (kw === 'enum') enumLine(out, at, x, y);
    else if (kw === 'properties') properties(out, at, x, y);
    else if (kw === 'required') required(out, at, x, y);
    else subschema(out, at, kw, x, y);
  }
  const rest = [...new Set([...Object.keys(a), ...Object.keys(b)])]
    .filter((kw) => !STRUCTURE.includes(kw))
    .sort();
  for (const kw of rest) {
    const x = own(a, kw);
    const y = own(b, kw);
    if (same(x, y)) continue;
    if (VALUE_KEYWORDS.has(kw)) value(out, path + seg(kw), kw, x, y);
    else notCompared(out, path + seg(kw), `${kw} differs`);
  }
}

/**
 * The differences from `before` to `after`, in walk order:
 * `[{ path, change: 'added' | 'removed' | 'changed' | 'not-compared', detail }]`, `path` a JSON
 * Pointer into the schemas. Empty when they are the same. Never throws.
 */
export function diffSchemas(before, after) {
  const out = [];
  try {
    walk(out, '', before, after);
  } catch (e) {
    notCompared(out, '/', `the schemas could not be compared (${e && e.message})`);
  }
  return out;
}
