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
const TRIGGER_RULES = ['all_success', 'all_failed', 'all_done', 'all_skipped', 'one_success', 'one_failed', 'none_failed',
  'none_failed_min_one_success', 'none_skipped', 'always'];
const BRANCH_OPS = ['==', '!=', '<', '>', 'in', 'exists'];
/** A completion's status that skips the task the call was. */
const COMPLETION_SKIPPED = 'skipped';
const GROUP_ID = /^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$/;
const TEMPLATE = /\{\{\w+(\.\w+)*\}\}/;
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

const NODE_FIELDS = ['dependencies', 'retries', 'retryDelay', 'pool', 'poolSlots', 'priorityWeight', 'dependsOnPast', 'triggerRule',
  'retryExponentialBackoff', 'maxRetryDelay', 'executionTimeout',
  // Authoring: the task group it is shown in, the setups it tears down,
  // whether its failure fails the run.
  'group', 'teardownFor', 'onFailureFailRun',
  // Mapping: the list it is mapped over ("{{fetch.response.items}}"), and
  // how its waiting weight is made from priorityWeight.
  'expandOver', 'weightRule',
  // The assets (by ID) the task updates when it succeeds.
  'outlets'];
// The names templates read a run's context by: no node may take one.
const RESERVED_NODE_IDS = ['params', 'run', 'event', 'map'];
// Weight rules (Airflow's): priority_weight plus every later task's
// (downstream, core's default), every earlier task's (upstream), or alone.
const WEIGHT_RULE_DOWNSTREAM = 'downstream';
const WEIGHT_RULE_UPSTREAM = 'upstream';
const WEIGHT_RULE_ABSOLUTE = 'absolute';
const WEIGHT_RULES = [WEIGHT_RULE_DOWNSTREAM, WEIGHT_RULE_UPSTREAM, WEIGHT_RULE_ABSOLUTE];
const OVER = /^\{\{(\w+)((?:\.\w+)*)\}\}$/;
const MAP_REF = /\{\{map\.(\w+)/g;

/** A task's mapping and weight rule, checked as core checks them. */
function mapping(nodeId, nodeType, metadata, fields) {
  const weightRule = isSet(fields.weightRule) ? oneOf('weight_rule', fields.weightRule, WEIGHT_RULES) : undefined;
  const refs = [...JSON.stringify(metadata === undefined ? null : metadata).matchAll(MAP_REF)].map((m) => m[1]);
  if (!isSet(fields.expandOver)) {
    if (refs.length > 0) throw new TypeError(`${nodeId} reads {{map.${refs[0]}}} but is not mapped (expandOver)`);
    return { weight_rule: weightRule };
  }
  const m = typeof fields.expandOver === 'string' ? OVER.exec(fields.expandOver) : null;
  if (!m) {
    throw new TypeError(`expandOver must be one template naming an upstream and a path into its output, as {{fetch.items}}; got ${JSON.stringify(fields.expandOver)}`);
  }
  if (!(fields.dependencies || []).includes(m[1])) {
    throw new TypeError(`expandOver reads ${m[1]}, which is not a direct upstream of ${nodeId} (list it in its dependencies)`);
  }
  if (nodeType === 'branch' || nodeType === 'sensor') throw new TypeError(`a ${nodeType} cannot be mapped`);
  if (isSet(fields.teardownFor)) throw new TypeError('a teardown cannot be mapped');
  for (const r of refs) {
    if (r !== 'index' && r !== 'item') throw new TypeError(`{{map.${r}}} is no map field; a mapped task reads {{map.index}} and {{map.item}}`);
  }
  return { expand: { over: fields.expandOver }, weight_rule: weightRule };
}
const PARAM_TYPES = ['string', 'integer', 'number', 'boolean', 'array', 'object'];
const PARAM_NAME = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/;

function backoff(value) {
  if (!isSet(value)) return undefined;
  if (typeof value !== 'number' || !Number.isFinite(value) || (value !== 0 && (value < 1 || value > 10))) {
    throw new RangeError(`retry_exponential_backoff must be 0 or from 1 to 10, got ${value}`);
  }
  return value || undefined;
}

/** A task's group and teardown settings, checked as core checks them. */
function authoring(nodeId, fields) {
  if (isSet(fields.group) && (typeof fields.group !== 'string' || !GROUP_ID.test(fields.group))) {
    throw new TypeError(`group ${JSON.stringify(fields.group)} is not a group ID: names of letters, digits, _ and -, nested with dots`);
  }
  const teardownFor = strings('teardown_for', fields.teardownFor);
  const failsRun = bool('on_failure_fail_run', fields.onFailureFailRun);
  if (failsRun && !teardownFor) throw new TypeError('on_failure_fail_run is for a teardown (a task with teardownFor)');
  if (teardownFor && isSet(fields.triggerRule)) {
    throw new TypeError('a teardown takes no trigger_rule: it runs once its upstreams are done and a setup succeeded');
  }
  if (teardownFor && teardownFor.includes(nodeId)) throw new TypeError(`${nodeId} tears itself down`);
  return { group: fields.group, teardown_for: teardownFor, on_failure_fail_run: failsRun ? true : undefined };
}

/** A DAG task. Built by httpNode and sensorNode. */
class DAGNode {
  constructor(nodeId, nodeType, strategy, metadata, fields = {}) {
    checkKeys('DAGNode', fields, NODE_FIELDS);
    if (RESERVED_NODE_IDS.includes(nodeId)) {
      throw new RangeError(`node id ${JSON.stringify(nodeId)} is reserved: templates read the run's ${nodeId} as {{${nodeId}.<name>}}`);
    }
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
      retry_exponential_backoff: backoff(fields.retryExponentialBackoff),
      max_retry_delay: duration('max_retry_delay', fields.maxRetryDelay),
      execution_timeout: duration('execution_timeout', fields.executionTimeout),
      outlets: strings('outlets', fields.outlets),
      metadata,
      ...authoring(nodeId, fields),
      ...mapping(nodeId, nodeType, metadata, fields),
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

const scalar = (v) => typeof v === 'string' || typeof v === 'boolean' || (typeof v === 'number' && Number.isFinite(v));

/** A branch condition: value (a template, "{{fetch.response.env}}")
 *  compared to literal: == and != a string, number or boolean; < and > a
 *  number; in an array of them; exists takes none. */
function when(value, op, literal) {
  if (typeof value !== 'string' || !TEMPLATE.test(value)) {
    throw new TypeError(`when.value ${JSON.stringify(value)} names nothing to read: write a template, e.g. {{fetch.status}}`);
  }
  oneOf('when.op', op, BRANCH_OPS);
  if (op === 'exists') {
    if (isSet(literal)) throw new TypeError('when.op exists takes no literal');
  } else if (op === '==' || op === '!=') {
    if (!scalar(literal)) throw new TypeError(`when.op ${op} needs a literal string, number or boolean`);
  } else if (op === '<' || op === '>') {
    if (typeof literal !== 'number' || !Number.isFinite(literal)) throw new TypeError(`when.op ${op} needs a literal number`);
  } else if (!Array.isArray(literal) || literal.length === 0 || !literal.every(scalar)) {
    throw new TypeError('when.op in needs a literal array of strings, numbers or booleans');
  }
  return compact({ value, op, literal });
}

/** A branch's choice: cases [{ when: when(...), follow: [task IDs] }],
 *  the first holding naming the tasks right after it to run; none holding,
 *  default does (none: every one is skipped). */
class Branch {
  constructor({ cases, default: def, ...rest } = {}) {
    checkKeys('Branch', rest, []);
    if (!Array.isArray(cases) || cases.length === 0) throw new TypeError('a branch needs at least one case');
    const wireCases = cases.map((c, i) => {
      checkKeys(`branch case ${i + 1}`, c, ['when', 'follow']);
      if (!c.when || typeof c.when.op !== 'string') throw new TypeError(`branch case ${i + 1} needs when(...)`);
      if (!Array.isArray(c.follow) || c.follow.some((s) => typeof s !== 'string' || !s)) {
        throw new TypeError(`branch case ${i + 1}: follow must be an array of task IDs`);
      }
      return { when: c.when, follow: c.follow };
    });
    this._wire = compact({ cases: wireCases, default: strings('default', def) });
  }

  toJSON() {
    return this._wire;
  }
}

/** A branch task, calling nothing: branch is a Branch; fields as httpNode's. */
function branchNode(id, strategy, branch, fields = {}) {
  return new DAGNode(id, 'branch', strategy, instance('branchNode branch', branch, Branch, { required: true }), fields);
}

/** One answer of an approval and the tasks right after it that run when it
 *  is chosen (none: it names none; when any option names some, the
 *  approval branches). */
function option(label, follow) {
  return { label: text('option label', label, { required: true }), follow: isSet(follow) ? strings('follow', follow) : null };
}

/** An approval node's question (Airflow's HITLOperator): subject and body
 *  (templates, as a body's), the options to choose among (labels or
 *  option(...); multiple: more than one), params the answer's form (Params),
 *  assignedUsers the user IDs who may answer (none: the automation's
 *  owner), responseTimeout how long it waits (default 7 days) and defaults
 *  the options it takes then (none: the task fails). */
class Approval {
  constructor({ subject, body, options, multiple, params, assignedUsers, responseTimeout, defaults, ...rest } = {}) {
    checkKeys('Approval', rest, []);
    if (!Array.isArray(options) || options.length === 0) throw new TypeError('an approval needs options to choose among');
    const opts = options.map((o) => (typeof o === 'string' ? option(o) : option(o && o.label, o && o.follow)));
    const labels = opts.map((o) => o.label);
    if (new Set(labels).size !== labels.length) throw new TypeError(`an approval lists an option twice: ${labels.join(', ')}`);
    const users = strings('assignedUsers', assignedUsers);
    if (users && new Set(users).size !== users.length) throw new TypeError("an approval's assignedUsers are user IDs, each once");
    const defs = strings('defaults', defaults);
    for (const d of defs || []) {
      if (!labels.includes(d)) throw new TypeError(`approval default ${JSON.stringify(d)} is not one of its options`);
    }
    if (defs && defs.length > 1 && !multiple) throw new TypeError('an approval that is not multiple takes one default');
    const wireParams = {};
    for (const [name, p] of Object.entries(object('params', params) || {})) {
      instance(`approval param ${name}`, p, Param, { required: true });
      if (defs && defs.length && p._wire.required && !('default' in p._wire)) {
        throw new TypeError(`an approval with defaults takes its params' defaults when it times out; param ${name} is required and has none`);
      }
      wireParams[name] = p;
    }
    this._wire = compact({
      subject: text('subject', subject, { required: true }),
      body: text('body', body),
      options: opts,
      multiple: bool('multiple', multiple) ? true : undefined,
      params: Object.keys(wireParams).length ? wireParams : undefined,
      assigned_users: users,
      response_timeout: duration('response_timeout', responseTimeout),
      defaults: defs,
    });
  }

  toJSON() {
    return this._wire;
  }
}

const RUN_ENDS = ['completed', 'failed'];
const ON_PARENT_ENDS = ['terminate', 'abandon'];
const DEADLINE_REFERENCES = ['queued_at', 'logical_time', 'started_at'];

function runEnds(what, value) {
  const states = strings(what, value);
  if (!states) return undefined;
  states.forEach((s) => oneOf(what, s, RUN_ENDS));
  if (new Set(states).size !== states.length) throw new TypeError(`${what} names a state twice`);
  return states;
}

/** A run_automation task's settings: the automation whose run it starts
 *  (automationId, the same owner's), its conf (that automation's params;
 *  strings may be templates, one that is a single template takes the value
 *  it names), and, with wait, the ends of that run that let the task succeed
 *  (allowedStates, default completed) or fail it (failedStates, default
 *  failed), how long it waits (timeout), and whether that run is marked
 *  failed when the task ends first (onParentEnd 'terminate', the default)
 *  or left to go on ('abandon'). */
class RunAutomation {
  constructor(automationId, opts = {}) {
    checkKeys('RunAutomation', opts, ['conf', 'wait', 'allowedStates', 'failedStates', 'onParentEnd', 'timeout']);
    const wait = bool('wait', opts.wait);
    if (!wait && ['allowedStates', 'failedStates', 'onParentEnd', 'timeout'].some((k) => isSet(opts[k]))) {
      throw new TypeError('allowedStates, failedStates, onParentEnd and timeout are for a run_automation task that waits');
    }
    const allowed = runEnds('allowed_states', opts.allowedStates);
    const failed = runEnds('failed_states', opts.failedStates);
    const both = (allowed || []).filter((s) => (failed || []).includes(s));
    if (both.length > 0) throw new TypeError(`allowed_states and failed_states both name ${both.join(', ')}`);
    this._wire = compact({
      automation_id: text('automation_id', automationId, { required: true }),
      conf: object('conf', opts.conf),
      wait: wait ? true : undefined,
      allowed_states: allowed,
      failed_states: failed,
      on_parent_end: isSet(opts.onParentEnd) ? oneOf('on_parent_end', opts.onParentEnd, ON_PARENT_ENDS) : undefined,
      timeout: duration('timeout', opts.timeout),
    });
  }

  toJSON() {
    return this._wire;
  }
}

/** An approval task, which waits, holding no node, for its users' answer:
 *  approval is an Approval; fields as httpNode's. */
function approvalNode(id, strategy, approval, fields = {}) {
  return new DAGNode(id, 'approval', strategy, instance('approvalNode approval', approval, Approval, { required: true }), fields);
}

/** A run_automation task: run is a RunAutomation; fields as httpNode's. */
function runAutomationNode(id, strategy, run, fields = {}) {
  return new DAGNode(id, 'run_automation', strategy, instance('runAutomationNode run', run, RunAutomation, { required: true }), fields);
}

/** When a run not finished yet is late: reference ('queued_at',
 *  'logical_time', 'started_at') plus interval ("30m"); its miss notifies at
 *  notify ('flash' or 'pushover') and starts automationId; one at least. */
function deadline(reference, interval, { notify, automationId, ...rest } = {}) {
  checkKeys('deadline', rest, []);
  if (isSet(notify)) oneOf('deadline notify', notify, ['none', 'flash', 'pushover']);
  if (!['flash', 'pushover'].includes(notify) && !isSet(automationId)) {
    throw new TypeError('a deadline does nothing when missed: give it notify (flash or pushover) or automationId');
  }
  return compact({
    reference: oneOf('deadline reference', reference, DEADLINE_REFERENCES),
    interval: duration('deadline interval', text('deadline interval', interval, { required: true })),
    notify,
    automation_id: text('automation_id', automationId),
  });
}

/** Starts automationId when a run, or one of tasks' tries, ends one way
 *  (TriggerConfig's onFailure, onSuccess, onRetry). */
function callback(automationId, { tasks, ...rest } = {}) {
  checkKeys('callback', rest, []);
  const named = strings('callback tasks', tasks);
  if (named && new Set(named).size !== named.length) throw new TypeError('a callback names a task twice');
  return compact({ automation_id: text('automation_id', automationId, { required: true }), tasks: named });
}

function isCallback(what, value) {
  if (!isSet(value)) return undefined;
  if (typeof value !== 'object' || typeof value.automation_id !== 'string') throw new TypeError(`${what} must be a callback(...)`);
  return value;
}

/** A task group with what its first tasks wait for, or a tooltip. */
function group(groupId, { tooltip, dependencies, ...rest } = {}) {
  checkKeys('group', rest, []);
  if (typeof groupId !== 'string' || !GROUP_ID.test(groupId)) throw new TypeError(`group ${JSON.stringify(groupId)} is not a group ID`);
  return compact({ group_id: groupId, tooltip: text('tooltip', tooltip), dependencies: strings('dependencies', dependencies) });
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
    checkKeys('TriggerConfig', opts, ['periodic', 'event', 'asset', 'retries', 'retryDelay', 'maxActiveRuns', 'sla', 'maxActiveTasks', 'dagrunTimeout',
      'deadlines', 'onFailure', 'onSuccess', 'onRetry']);
    if (isSet(opts.deadlines)) {
      if (!Array.isArray(opts.deadlines) || opts.deadlines.some((d) => !d || typeof d.reference !== 'string')) {
        throw new TypeError('deadlines must be deadline(...)s');
      }
      if (opts.deadlines.length > 10) throw new RangeError(`an automation has at most 10 deadlines, got ${opts.deadlines.length}`);
      const names = opts.deadlines.map((d) => `${d.reference}+${d.interval}`);
      if (new Set(names).size !== names.length) throw new TypeError('a deadline is given twice');
    }
    this._wire = compact({
      periodic: instance('periodic', opts.periodic, PeriodicTrigger),
      event: instance('event', opts.event, EventTrigger),
      asset: instance('asset', opts.asset, AssetTrigger),
      retries: integer('retries', opts.retries, 0),
      retry_delay: duration('retry_delay', opts.retryDelay),
      max_active_runs: integer('max_active_runs', opts.maxActiveRuns, 0),
      sla: duration('sla', opts.sla),
      max_active_tasks: integer('max_active_tasks', opts.maxActiveTasks, 0, 1000),
      dagrun_timeout: duration('dagrun_timeout', opts.dagrunTimeout),
      deadlines: opts.deadlines && opts.deadlines.length > 0 ? opts.deadlines : undefined,
      on_failure: isCallback('onFailure', opts.onFailure),
      on_success: isCallback('onSuccess', opts.onSuccess),
      on_retry: isCallback('onRetry', opts.onRetry),
    });
  }

  toJSON() {
    return this._wire;
  }
}

/**
 * One param of a DAG, a JSON-Schema subset core checks a run's conf
 * against: its type, its default, the values it may take (enum; minimum and
 * maximum for numbers; minLength, maxLength and pattern, RE2, for strings),
 * and required (with no default, a run triggered by hand must give it).
 */
class Param {
  constructor(type, opts = {}) {
    checkKeys('Param', opts, ['default', 'enum', 'minimum', 'maximum', 'minLength', 'maxLength', 'pattern', 'required', 'description']);
    if (isSet(opts.enum) && !Array.isArray(opts.enum)) {
      throw new TypeError('param enum must be an array');
    }
    for (const bound of ['minimum', 'maximum']) {
      if (isSet(opts[bound]) && (typeof opts[bound] !== 'number' || !Number.isFinite(opts[bound]))) {
        throw new TypeError(`param ${bound} must be a number`);
      }
    }
    this._wire = compact({
      type: oneOf('param type', type, PARAM_TYPES),
      default: opts.default,
      enum: opts.enum,
      minimum: opts.minimum,
      maximum: opts.maximum,
      min_length: integer('min_length', opts.minLength, 0),
      max_length: integer('max_length', opts.maxLength, 0),
      pattern: text('pattern', opts.pattern),
      required: bool('required', opts.required) ? true : undefined,
      description: text('description', opts.description),
    });
  }

  toJSON() {
    return this._wire;
  }
}

/** An automation's DAG: its id, name (the id when unset), DAGNodes, and the
 *  params each run is given ({name: Param}), read as {{params.<name>}}. */
class DAGConfig {
  constructor(opts = {}) {
    checkKeys('DAGConfig', opts, ['dagId', 'name', 'description', 'nodes', 'params', 'groups']);
    const nodes = opts.nodes || [];
    if (!Array.isArray(nodes) || nodes.some((n) => !(n instanceof DAGNode))) {
      throw new TypeError('DAGConfig nodes must be DAGNodes (httpNode, sensorNode, branchNode)');
    }
    if (isSet(opts.groups) && (!Array.isArray(opts.groups) || opts.groups.some((g) => !g || typeof g.group_id !== 'string'))) {
      throw new TypeError('DAGConfig groups must be group(...)s');
    }
    const params = object('params', opts.params);
    for (const [name, p] of Object.entries(params || {})) {
      if (!PARAM_NAME.test(name)) {
        throw new RangeError(`param ${JSON.stringify(name)}: a name is a letter or _ then letters, digits or _`);
      }
      if (!(p instanceof Param)) {
        throw new TypeError(`param ${name} must be a Param`);
      }
    }
    const dagId = text('dag_id', opts.dagId, { required: true });
    this._wire = compact({
      dag_id: dagId,
      name: text('dag name', opts.name) || dagId,
      description: text('dag description', opts.description),
      nodes,
      params: params && Object.keys(params).length > 0 ? params : undefined,
      groups: opts.groups && opts.groups.length > 0 ? opts.groups : undefined,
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
  DAGNode, httpNode, sensorNode, PeriodicTrigger, EventTrigger, TriggerConfig, Param, DAGConfig, CreateAutomationRequest,
  Branch, branchNode, when, group, TRIGGER_RULES, COMPLETION_SKIPPED,
  WEIGHT_RULE_DOWNSTREAM, WEIGHT_RULE_UPSTREAM, WEIGHT_RULE_ABSOLUTE,
  AssetTrigger, allOf, anyOf,
  Approval, approvalNode, option,
  RunAutomation, runAutomationNode, deadline, callback,
};
