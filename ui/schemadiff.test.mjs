// Tests of the schema diff behind the Catalogue page's Compare control: `node --test 'ui/*.test.mjs'`.
// Not embedded in the hub (src/assets.rs excludes `*.test.mjs`).

import { test } from 'node:test';
import assert from 'node:assert/strict';

import { diffSchemas } from './schemadiff.js';

const order = {
  type: 'object',
  properties: {
    id: { type: 'string' },
    quantity: { type: 'integer' },
  },
  required: ['id'],
};

const find = (diff, path) => diff.filter((d) => d.path === path);

test('diff_of_identical_schemas_is_empty', () => {
  assert.deepEqual(diffSchemas(order, structuredClone(order)), []);
  assert.deepEqual(diffSchemas({}, {}), []);
});

test('diff_reports_added_and_removed_properties', () => {
  const after = structuredClone(order);
  after.properties.total = { type: 'number' };
  delete after.properties.quantity;
  const diff = diffSchemas(order, after);
  assert.deepEqual(find(diff, '/properties/total'), [
    { path: '/properties/total', change: 'added', detail: 'property total added' },
  ]);
  assert.deepEqual(find(diff, '/properties/quantity'), [
    { path: '/properties/quantity', change: 'removed', detail: 'property quantity removed' },
  ]);
  assert.equal(diff.length, 2);
  // The other way round, the same properties swap sides.
  const back = diffSchemas(after, order);
  assert.equal(find(back, '/properties/total')[0].change, 'removed');
  assert.equal(find(back, '/properties/quantity')[0].change, 'added');
});

test('diff_reports_required_changes', () => {
  const after = structuredClone(order);
  after.required = ['quantity'];
  const diff = diffSchemas(order, after);
  assert.deepEqual(diff, [
    { path: '/required/quantity', change: 'added', detail: 'quantity is now required' },
    { path: '/required/id', change: 'removed', detail: 'id is no longer required' },
  ]);
  // A missing `required` is the empty list.
  const none = structuredClone(order);
  delete none.required;
  assert.deepEqual(diffSchemas(none, order), [
    { path: '/required/id', change: 'added', detail: 'id is now required' },
  ]);
});

test('diff_reports_type_and_enum_changes', () => {
  const before = { type: 'object', properties: { status: { type: 'string', enum: ['NEW', 'PAID'] } } };
  const after = { type: 'object', properties: { status: { type: ['string', 'null'], enum: ['NEW', 'SHIPPED'] } } };
  const diff = diffSchemas(before, after);
  assert.deepEqual(find(diff, '/properties/status/type'), [
    { path: '/properties/status/type', change: 'changed', detail: 'type "string" → ["string","null"]' },
  ]);
  assert.deepEqual(find(diff, '/properties/status/enum'), [
    { path: '/properties/status/enum', change: 'changed', detail: 'enum added "SHIPPED", removed "PAID"' },
  ]);
  assert.equal(diff.length, 2);
  // An enum that only changes order is the same enum.
  const reordered = structuredClone(before);
  reordered.properties.status.enum = ['PAID', 'NEW'];
  assert.deepEqual(diffSchemas(before, reordered), []);
  // A keyword appearing on one side only.
  assert.deepEqual(diffSchemas({ type: 'string' }, { type: 'string', enum: ['A'] }), [
    { path: '/enum', change: 'added', detail: 'enum ["A"] added' },
  ]);
});

test('diff_walks_nested_objects_and_array_items', () => {
  const before = {
    type: 'object',
    properties: {
      customer: { type: 'object', properties: { name: { type: 'string' } } },
      lines: { type: 'array', items: { type: 'object', properties: { sku: { type: 'string' } }, required: ['sku'] } },
    },
  };
  const after = structuredClone(before);
  after.properties.customer.properties.email = { type: 'string' };
  after.properties.lines.items.properties.sku.type = 'integer';
  after.properties.lines.items.required = [];
  const diff = diffSchemas(before, after);
  assert.deepEqual(diff, [
    { path: '/properties/customer/properties/email', change: 'added', detail: 'property email added' },
    { path: '/properties/lines/items/properties/sku/type', change: 'changed', detail: 'type "string" → "integer"' },
    { path: '/properties/lines/items/required/sku', change: 'removed', detail: 'sku is no longer required' },
  ]);
});

test('diff_reports_unsupported_keywords', () => {
  const before = {
    type: 'object',
    properties: {
      address: { $ref: '#/$defs/Address' },
      payment: { oneOf: [{ type: 'string' }, { type: 'integer' }] },
    },
    'x-vendor': 1,
  };
  const after = {
    type: 'object',
    properties: {
      address: { $ref: '#/$defs/PostalAddress' },
      payment: { oneOf: [{ type: 'string' }] },
    },
    'x-vendor': 2,
  };
  let diff;
  assert.doesNotThrow(() => { diff = diffSchemas(before, after); });
  for (const [path, keyword] of [
    ['/properties/address/$ref', '$ref'],
    ['/properties/payment/oneOf', 'oneOf'],
    ['/x-vendor', 'x-vendor'],
  ]) {
    const lines = find(diff, path);
    assert.equal(lines.length, 1, `${path}: ${JSON.stringify(diff)}`);
    assert.equal(lines[0].change, 'not-compared');
    assert.ok(lines[0].detail.includes(keyword), lines[0].detail);
  }
  assert.equal(diff.length, 3);
  // The same unsupported keyword with the same value on both sides is not a difference.
  assert.deepEqual(diffSchemas(before, structuredClone(before)), []);
  // Neither junk nor a schema that is not an object throws.
  assert.doesNotThrow(() => diffSchemas(null, { type: 'object' }));
  assert.doesNotThrow(() => diffSchemas({ properties: 3, required: 'x', items: [1] }, { properties: null }));
  assert.equal(diffSchemas(null, { type: 'object' })[0].change, 'not-compared');
});

test('diff_reports_properties_named_like_object_members', () => {
  const before = { type: 'object', properties: { id: { type: 'string' } } };
  for (const name of ['constructor', 'toString', '__proto__', 'hasOwnProperty']) {
    const after = JSON.parse(`{"type":"object","properties":{"id":{"type":"string"},"${name}":{"type":"string"}}}`);
    assert.deepEqual(diffSchemas(before, after), [
      { path: `/properties/${name}`, change: 'added', detail: `property ${name} added` },
    ], name);
    assert.deepEqual(diffSchemas(after, before), [
      { path: `/properties/${name}`, change: 'removed', detail: `property ${name} removed` },
    ], name);
  }
});

test('diff_tells_a_missing_keyword_from_a_null_one', () => {
  assert.deepEqual(diffSchemas({ type: 'string' }, { type: 'string', default: null }), [
    { path: '/default', change: 'added', detail: 'default null added' },
  ]);
  assert.deepEqual(diffSchemas({ type: 'string', default: null }, { type: 'string' }), [
    { path: '/default', change: 'removed', detail: 'default null removed' },
  ]);
  assert.deepEqual(diffSchemas({ type: 'string', default: null }, { type: 'string', default: null }), []);
});
