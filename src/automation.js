/**
 * Typed automation requests: each builder checks its values as core does and
 * serializes (toJSON) to exactly the wire JSON core's strict decoder reads.
 *
 * @example
 *   const req = new CreateAutomationRequest({
 *     name: 'nightly-sync',
 *     triggerType: 'periodic',
 *     triggerConfig: new TriggerConfig({ periodic: new PeriodicTrigger('0 3 * * *') }),
 *     dagConfig: new DAGConfig({
 *       dagId: 'nightly-sync',
 *       nodes: [httpNode('fetch', 'any_node', new HTTPSettings({ app: appCall('weather', '/api/sync'), method: 'POST' }))],
 *     }),
 *   });
 *   await client.automation().create(req);
 */

const net = require('node:net');
const { checkAppName, checkAppPath } = require('./address');

const STRATEGIES = ['raft_leader', 'any_node', 'all_nodes', 'local_only'];
const TRIGGER_RULES = ['all_success', 'all_done', 'one_success', 'one_failed', 'none_failed'];
const SENSOR_WAITS = ['event', 'file', 'time', 'pubsub'];
const CATCHUPS = ['latest', 'all'];
const DURATION = /^(\d+(\.\d+)?(ns|us|µs|ms|s|m|h))+$/;

const isSet = (v) => v !== undefined && v !== null;

function compact(wire) {
  const out = {};
  for (const [k, v] of Object.entries(wire)) if (isSet(v)) out[k] = v;
  return out;
}

function checkKeys(what, opts, allowed) {
  for (const k of Object.keys(opts)) {
    if (!allowed.includes(k)) throw new TypeError(`${what}: unknown field ${k}; known: ${allowed.join(', ')}`);
  }
}

function oneOf(what, value, allowed) {
  if (!allowed.includes(value)) throw new TypeError(`${what} ${JSON.stringify(value)} must be one of ${allowed.join(', ')}`);
  return value;
}

function duration(what, value) {
  if (!isSet(value)) return undefined;
  if (typeof value !== 'string' || !DURATION.test(value)) {
    throw new TypeError(`${what} ${JSON.stringify(value)} is not a duration such as "30s", "5m" or "1h30m"`);
  }
  return value;
}

function integer(what, value, min = -Infinity, max = Infinity) {
  if (!isSet(value)) return undefined;
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new TypeError(`${what} ${JSON.stringify(value)} must be an integer from ${min} to ${max}`);
  }
  return value;
}

function text(what, value, { required = false } = {}) {
  if (!isSet(value) && !required) return undefined;
  if (typeof value !== 'string' || !value) throw new TypeError(`${what} must be a non-empty string`);
  return value;
}

function bool(what, value) {
  if (!isSet(value)) return undefined;
  if (typeof value !== 'boolean') throw new TypeError(`${what} must be true or false`);
  return value;
}

function strings(what, value, { required = false } = {}) {
  if (!isSet(value) && !required) return undefined;
  if (!Array.isArray(value) || (required && value.length === 0) || value.some((s) => typeof s !== 'string' || !s)) {
    throw new TypeError(`${what} must be ${required ? 'a non-empty' : 'an'} array of non-empty strings`);
  }
  return value;
}

function object(what, value) {
  if (!isSet(value)) return undefined;
  if (typeof value !== 'object' || Array.isArray(value)) throw new TypeError(`${what} must be an object`);
  return value;
}

function instance(what, value, cls, { required = false } = {}) {
  if (!isSet(value) && !required) return undefined;
  if (!(value instanceof cls)) throw new TypeError(`${what} must be a ${cls.name}`);
  return value;
}

/** An app's endpoint by name, never by address: { app, path, protocol: 'http' }. */
class AppCall {
  constructor(app, path) {
    this.app = checkAppName(app);
    this.path = checkAppPath(path);
    this.protocol = 'http';
  }

  toJSON() {
    return { app: this.app, path: this.path, protocol: this.protocol };
  }
}

/** The AppCall for an app's endpoint. */
function appCall(app, path) {
  return new AppCall(app, path);
}

const OWN_NAMES = ['localhost', 'host.docker.internal'];
const OWN_ADDRESSES = new net.BlockList();
OWN_ADDRESSES.addSubnet('127.0.0.0', 8, 'ipv4');
OWN_ADDRESSES.addAddress('0.0.0.0', 'ipv4');
OWN_ADDRESSES.addSubnet('169.254.0.0', 16, 'ipv4');
OWN_ADDRESSES.addAddress('::1', 'ipv6');
OWN_ADDRESSES.addAddress('::', 'ipv6');
OWN_ADDRESSES.addSubnet('fe80::', 10, 'ipv6');

/** Whether host only ever means the machine using it: a loopback,
 * unspecified or link-local address, its own name or any name under it
 * (RFC 6761), or a container's host. */
function ownMachine(host) {
  const h = host.toLowerCase().replace(/^\[|\]$/g, '').replace(/\.$/, '');
  if (OWN_NAMES.includes(h) || h.endsWith('.localhost')) return true;
  const family = net.isIP(h);
  return family !== 0 && OWN_ADDRESSES.check(h, family === 4 ? 'ipv4' : 'ipv6');
}

/** Accepts what core does in an http-api task's url: a core path
 * ('/apps/...'), called on the node running the step, or an absolute http(s)
 * URL of another machine. A URL naming the machine using it (loopback, its
 * own name) is refused: stored in a replicated automation, it sends whichever
 * node runs the step to itself. An app is called by name, an AppCall. A url
 * still holding a template ({{node.field}}) in place of its scheme or host is
 * checked by core once it is filled in. */
function checkCallURL(raw) {
  if (raw === undefined || (raw.startsWith('/') && !raw.startsWith('//'))) return raw;
  let u = null;
  try {
    u = new URL(raw);
  } catch {
    u = null;
  }
  if (!u || (u.protocol !== 'http:' && u.protocol !== 'https:') || !u.hostname) {
    if (raw.includes('{{')) return raw;
    throw new TypeError(`HTTPSettings url ${JSON.stringify(raw)} is neither a path (/apps/...) nor an http(s) URL`);
  }
  if (ownMachine(u.hostname)) {
    const path = u.pathname + u.search;
    throw new TypeError(`HTTPSettings url ${JSON.stringify(raw)} names this machine's own address, which sends whichever node runs the step to itself; `
      + `call an app by name with an AppCall (core's AppRef: app, path ${path}, protocol http), or core by its path (${path})`);
  }
  return raw;
}

const HTTP_FIELDS = ['url', 'app', 'method', 'contentType', 'headers', 'body', 'timeoutMs', 'maxRetries', 'backoffMs',
  'backoffMultiplier', 'maxBackoffMs', 'expectedStatus', 'asyncTimeoutMs', 'deferrable', 'vaultCredentialId',
  'vaultAuthFormat', 'vaultHeaderName', 'vaultHeaderPrefix'];

/** An http-api task's call: to exactly one of url or app (an AppCall). */
class HTTPSettings {
  constructor(opts = {}) {
    checkKeys('HTTPSettings', opts, HTTP_FIELDS);
    if (isSet(opts.url) === isSet(opts.app)) throw new TypeError('HTTPSettings needs exactly one of url and app');
    if (isSet(opts.backoffMultiplier) && typeof opts.backoffMultiplier !== 'number') {
      throw new TypeError('HTTPSettings backoffMultiplier must be a number');
    }
    const headers = object('HTTPSettings headers', opts.headers);
    if (headers && Object.values(headers).some((v) => typeof v !== 'string')) {
      throw new TypeError('HTTPSettings headers must map names to strings');
    }
    this._wire = compact({
      url: checkCallURL(text('HTTPSettings url', opts.url)),
      app: instance('HTTPSettings app', opts.app, AppCall),
      method: text('HTTPSettings method', opts.method),
      content_type: text('HTTPSettings contentType', opts.contentType),
      headers,
      body: opts.body,
      timeout_ms: integer('HTTPSettings timeoutMs', opts.timeoutMs, 0),
      max_retries: integer('HTTPSettings maxRetries', opts.maxRetries, 0),
      backoff_ms: integer('HTTPSettings backoffMs', opts.backoffMs, 0),
      backoff_multiplier: opts.backoffMultiplier,
      max_backoff_ms: integer('HTTPSettings maxBackoffMs', opts.maxBackoffMs, 0),
      expected_status: integer('HTTPSettings expectedStatus', opts.expectedStatus, 100, 599),
      async_timeout_ms: integer('HTTPSettings asyncTimeoutMs', opts.asyncTimeoutMs, 0),
      deferrable: bool('HTTPSettings deferrable', opts.deferrable),
      vault_credential_id: text('HTTPSettings vaultCredentialId', opts.vaultCredentialId),
      vault_auth_format: text('HTTPSettings vaultAuthFormat', opts.vaultAuthFormat),
      vault_header_name: text('HTTPSettings vaultHeaderName', opts.vaultHeaderName),
      vault_header_prefix: text('HTTPSettings vaultHeaderPrefix', opts.vaultHeaderPrefix),
    });
  }

  toJSON() {
    return this._wire;
  }
}

/** What a sensor task waits for: wait_for 'event', 'file', 'time' or 'pubsub'. */
class Sensor {
  constructor(waitFor, fields = {}) {
    oneOf('sensor wait_for', waitFor, SENSOR_WAITS);
    checkKeys('Sensor', fields, ['eventType', 'paths', 'delay', 'channel', 'cache', 'match', 'timeout']);
    this._wire = compact({
      wait_for: waitFor,
      event_type: text('event sensor eventType', fields.eventType, { required: waitFor === 'event' }),
      paths: strings('file sensor paths', fields.paths, { required: waitFor === 'file' }),
      delay: duration('sensor delay', text('time sensor delay', fields.delay, { required: waitFor === 'time' })),
      channel: text('pubsub sensor channel', fields.channel, { required: waitFor === 'pubsub' }),
      cache: text('pubsub sensor cache', fields.cache),
      match: object('pubsub sensor match', fields.match),
      timeout: duration('sensor timeout', fields.timeout),
    });
  }

  toJSON() {
    return this._wire;
  }
}

/** Wait for an event of eventType published to the automation app. */
function eventSensor(eventType, { timeout } = {}) {
  return new Sensor('event', { eventType, timeout });
}

/** Wait delay (a duration) after the run's logical time. */
function timeSensor(delay, { timeout } = {}) {
  return new Sensor('time', { delay, timeout });
}

/** Wait for a change under one of paths, on the node the task is pinned to. */
function fileSensor(paths, { timeout } = {}) {
  return new Sensor('file', { paths, timeout });
}

/**
 * Wait for a message on a pub/sub channel of cache (core's default when
 * unset) whose fields equal match ({field: JSON value}; a dotted field
 * reaches into nested objects).
 */
function pubsubSensor(channel, { match, cache, timeout } = {}) {
  return new Sensor('pubsub', { channel, match, cache, timeout });
}

const NODE_FIELDS = ['dependencies', 'retries', 'retryDelay', 'pool', 'poolSlots', 'priorityWeight', 'dependsOnPast', 'triggerRule', 'outlets'];

/** A DAG task. Built by httpNode and sensorNode. */
class DAGNode {
  constructor(nodeId, nodeType, strategy, metadata, fields = {}) {
    checkKeys('DAGNode', fields, NODE_FIELDS);
    this._wire = compact({
      node_id: text('node id', nodeId, { required: true }),
      node_type: text('node type', nodeType, { required: true }),
      execution_strategy: oneOf('execution_strategy', strategy, STRATEGIES),
      dependencies: strings('dependencies', fields.dependencies),
      retries: integer('retries', fields.retries, 0, 10),
      retry_delay: duration('retry_delay', fields.retryDelay),
      pool: text('pool', fields.pool),
      pool_slots: integer('pool_slots', fields.poolSlots, 1),
      priority_weight: integer('priority_weight', fields.priorityWeight),
      depends_on_past: bool('depends_on_past', fields.dependsOnPast) ? true : undefined,
      trigger_rule: isSet(fields.triggerRule) ? oneOf('trigger_rule', fields.triggerRule, TRIGGER_RULES) : undefined,
      outlets: strings('outlets', fields.outlets),
      metadata,
    });
  }

  toJSON() {
    return this._wire;
  }
}

/** An http-api task: settings is an HTTPSettings; fields are the task's
 *  dependencies, retries, retryDelay, pool, poolSlots, priorityWeight,
 *  dependsOnPast and triggerRule. */
function httpNode(id, strategy, settings, fields = {}) {
  return new DAGNode(id, 'http-api', strategy, instance('httpNode settings', settings, HTTPSettings, { required: true }), fields);
}

/** A sensor task: sensor is a Sensor; fields as httpNode's. */
function sensorNode(id, strategy, sensor, fields = {}) {
  return new DAGNode(id, 'sensor', strategy, instance('sensorNode sensor', sensor, Sensor, { required: true }), fields);
}

/** A periodic trigger: a cron schedule read in timezone (UTC when unset). */
class PeriodicTrigger {
  constructor(schedule, opts = {}) {
    checkKeys('PeriodicTrigger', opts, ['timezone', 'timeoutMinutes', 'catchup', 'catchupWindow']);
    this._wire = compact({
      schedule: text('schedule', schedule, { required: true }),
      timezone: text('timezone', opts.timezone),
      timeout_minutes: integer('timeout_minutes', opts.timeoutMinutes, 0),
      catchup: isSet(opts.catchup) ? oneOf('catchup', opts.catchup, CATCHUPS) : undefined,
      catchup_window: duration('catchup_window', opts.catchupWindow),
    });
  }

  toJSON() {
    return this._wire;
  }
}

/** An event trigger: events of eventType, under paths for file events. */
class EventTrigger {
  constructor(eventType, opts = {}) {
    checkKeys('EventTrigger', opts, ['eventFilter', 'debounceMs', 'timeoutMinutes', 'paths']);
    const eventFilter = object('event_filter', opts.eventFilter);
    if (eventFilter && Object.values(eventFilter).some((v) => typeof v !== 'string')) {
      throw new TypeError('event_filter must map fields to strings');
    }
    this._wire = compact({
      event_type: text('event_type', eventType, { required: true }),
      event_filter: eventFilter,
      debounce_ms: integer('debounce_ms', opts.debounceMs, 0),
      timeout_minutes: integer('timeout_minutes', opts.timeoutMinutes, 0),
      paths: strings('paths', opts.paths),
    });
  }

  toJSON() {
    return this._wire;
  }
}

/** Checks an asset condition: an asset ID, or {all|any: [conditions]}. */
function assetCondition(what, c) {
  if (typeof c === 'string') return text(what, c, { required: true });
  const keys = c && typeof c === 'object' && !Array.isArray(c) ? Object.keys(c) : [];
  if (keys.length !== 1 || !['all', 'any'].includes(keys[0])) {
    throw new TypeError(`${what} must be an asset ID or {all|any: [...]}`);
  }
  const items = c[keys[0]];
  if (!Array.isArray(items) || items.length === 0) throw new TypeError(`${what} must list its conditions`);
  items.forEach((s, i) => assetCondition(`${what}.${keys[0]}[${i}]`, s));
  return c;
}

/** Every one of conditions (asset IDs, allOf, anyOf) holds. */
const allOf = (...conditions) => ({ all: conditions });
/** One of conditions (asset IDs, allOf, anyOf) holds. */
const anyOf = (...conditions) => ({ any: conditions });

/**
 * trigger_type 'asset': run once all of the conditions hold (every asset
 * updated since the last run) or any does. batch says whether a run takes
 * every pending event (true) or each event runs once (false); unset, a run
 * per event when one asset updated alone is enough, else batched.
 */
class AssetTrigger {
  constructor(opts = {}) {
    checkKeys('AssetTrigger', opts, ['all', 'any', 'batch']);
    const all = isSet(opts.all) && opts.all.length ? opts.all : undefined;
    const any = isSet(opts.any) && opts.any.length ? opts.any : undefined;
    if (!all === !any) throw new TypeError('an asset trigger takes all or any, one of them, non-empty');
    assetCondition('asset trigger', all ? { all } : { any });
    this._wire = compact({ all, any, batch: bool('batch', opts.batch) });
  }

  toJSON() {
    return this._wire;
  }
}

/** When an automation runs and how its runs are bounded. */
class TriggerConfig {
  constructor(opts = {}) {
    checkKeys('TriggerConfig', opts, ['periodic', 'event', 'asset', 'retries', 'retryDelay', 'maxActiveRuns', 'sla']);
    this._wire = compact({
      periodic: instance('periodic', opts.periodic, PeriodicTrigger),
      event: instance('event', opts.event, EventTrigger),
      asset: instance('asset', opts.asset, AssetTrigger),
      retries: integer('retries', opts.retries, 0),
      retry_delay: duration('retry_delay', opts.retryDelay),
      max_active_runs: integer('max_active_runs', opts.maxActiveRuns, 0),
      sla: duration('sla', opts.sla),
    });
  }

  toJSON() {
    return this._wire;
  }
}

/** An automation's DAG: its id, name (the id when unset) and DAGNodes. */
class DAGConfig {
  constructor(opts = {}) {
    checkKeys('DAGConfig', opts, ['dagId', 'name', 'description', 'nodes']);
    const nodes = opts.nodes || [];
    if (!Array.isArray(nodes) || nodes.some((n) => !(n instanceof DAGNode))) {
      throw new TypeError('DAGConfig nodes must be DAGNodes (httpNode, sensorNode)');
    }
    const dagId = text('dag_id', opts.dagId, { required: true });
    this._wire = compact({
      dag_id: dagId,
      name: text('dag name', opts.name) || dagId,
      description: text('dag description', opts.description),
      nodes,
    });
  }

  toJSON() {
    return this._wire;
  }
}

/** The body of POST /apps/automation/api/automations. nodeId is required by
 *  core for a local_only automation and sent only when set. */
class CreateAutomationRequest {
  constructor(opts = {}) {
    checkKeys('CreateAutomationRequest', opts, ['name', 'description', 'dagConfig', 'triggerType', 'triggerConfig', 'isEnabled', 'nodeId']);
    this._wire = compact({
      name: text('name', opts.name, { required: true }),
      description: text('description', opts.description),
      trigger_type: text('trigger_type', opts.triggerType),
      is_enabled: bool('is_enabled', opts.isEnabled),
      trigger_config: instance('trigger_config', opts.triggerConfig, TriggerConfig),
      dag_config: instance('dag_config', opts.dagConfig, DAGConfig, { required: true }),
      node_id: text('node_id', opts.nodeId),
    });
  }

  toJSON() {
    return this._wire;
  }
}

module.exports = {
  AppCall, appCall, HTTPSettings, Sensor, eventSensor, timeSensor, fileSensor, pubsubSensor,
  DAGNode, httpNode, sensorNode, PeriodicTrigger, EventTrigger, TriggerConfig, DAGConfig, CreateAutomationRequest,
  AssetTrigger, allOf, anyOf,
};
