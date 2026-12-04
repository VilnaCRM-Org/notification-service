import { check, sleep } from 'k6';
import http from 'k6/http';
import { Counter } from 'k6/metrics';

import ScenarioUtils from '../utils/scenarioUtils.js';
import Utils from '../utils/utils.js';

// Each iteration calls every operation of the notification history over REST and over GraphQL and measures each one
// under its own `op` tag (see `operations`). The reads use the owner `load-user-a`, which no mutation of the scenario
// touches; the mutations use the owner `load-user-b`, so a delete or a mark-all-read never empties the pages that the
// reads need.
// The publisher of the load-test stack (`load-test-publisher`) writes an event of type `load.test` every 100 ms for
// `load-user-a` and for `load-user-b` (a third of the events each), and the stack lets the history keep that type
// (`HISTORY_EVENT_TYPES=load.test:owner` in docker-compose.load_test.override.yml).
const scenarioName = 'history';
const readOwner = 'load-user-a';
const writeOwner = 'load-user-b';
// The first page holds this many notifications, so a next page exists once the owner holds more than that.
const pageLimit = 10;
// setup asks the unread count once a second, within the setup timeout of the kit (60 s).
const readinessAttempts = 45;
const jsonHeaders = { headers: { 'Content-Type': 'application/json' } };

// One entry per measured operation: the value of the `op` tag.
const operations = [
  'rest_page',
  'rest_next_page',
  'rest_unread_count',
  'rest_mark_read',
  'rest_mark_all_read',
  'rest_delete',
  'rest_status',
  'gql_page',
  'gql_next_page',
  'gql_unread_count',
  'gql_mark_read',
  'gql_mark_all_read',
  'gql_delete',
];
// The page of the write owner that the mutations take their ids from; it has no latency threshold of its own (the
// budget of the profile covers it) but its checks are tagged and have a threshold like those of the operations.
const mutationSourceOp = 'mutation_source_page';
// The page of the write owner that a 404 or a NOT_FOUND of a mutation is checked against; like the source page it has
// no latency threshold of its own, but its checks are tagged and have a threshold.
const raceVerifyOp = 'race_verify';
// The operations that take an id; each must apply at least one mutation in every selected profile.
const idOperations = ['rest_mark_read', 'gql_mark_read', 'rest_delete', 'gql_delete'];
const profiles = ['smoke', 'average', 'stress', 'spike'];

// A delete that finds the notification gone (another VU deleted it first) is counted here, once the page of the owner
// confirmed that the id is absent; an id that is still listed is a failed check and is not counted.
const deleteNotFound = new Counter('history_delete_not_found');
// A mark-read that finds the notification gone (another VU deleted it after the page was read) is counted here too,
// after the same confirmation.
const markReadNotFound = new Counter('history_mark_read_not_found');
// An operation that has no notification id or no next page to work on in this iteration is counted here.
const skippedOperations = new Counter('history_operations_skipped');
// A mutation that the service applied (204, or `true`), tagged with its `op`; a threshold requires more than 0 per op,
// so an endpoint that answered 404 for ids that exist cannot pass on not-found answers alone.
const mutationApplied = new Counter('history_mutation_applied');

const utils = new Utils();
const scenarioUtils = new ScenarioUtils(utils, scenarioName);
const baseUrl = utils.getBaseHttpUrl();
const graphqlUrl = `${baseUrl}/graphql`;

// Read once in the init stage: `open()`, which reads the config file, is not allowed inside `handleSummary`.
const scenarioConfig = utils.getConfig().endpoints[scenarioName];

export const options = scenarioUtils.getOptions();
addOperationThresholds(options.thresholds);

/**
 * Adds, for every selected profile, a p99 threshold for every operation with the budget `threshold` of the profile,
 * so each `op` tag becomes a sub-metric of `http_req_duration` that the summary can print, and a correctness
 * threshold (`checks` rate above 0.99, the bar of the aggregate) for every operation and for the mutation source
 * page, so that an operation whose checks all fail cannot hide in the aggregate. k6 2.3.0 evaluates the rate of an
 * operation without any check as passing, so an operation that was skipped in the whole run does not fail. The four
 * operations that take an id also need `history_mutation_applied` above 0, so that a run in which they only get
 * not-found answers fails.
 */
function addOperationThresholds(thresholds) {
  profiles.forEach(profile => {
    if (utils.getCLIVariable(`run_${profile}`) === 'false') {
      return;
    }
    operations.forEach(op => {
      thresholds[`http_req_duration{op:${op},test_type:${profile}}`] = [
        `p(99)<${scenarioConfig[profile].threshold}`,
      ];
    });
    [...operations, mutationSourceOp, raceVerifyOp].forEach(op => {
      thresholds[`checks{op:${op},test_type:${profile}}`] = ['rate>0.99'];
    });
    idOperations.forEach(op => {
      thresholds[`history_mutation_applied{op:${op},test_type:${profile}}`] = ['count>0'];
    });
  });
}

/** A check of the response, tagged with the `op` of the request so that its threshold is per operation. */
function verify(res, op, name, test) {
  return check(res, { [name]: test }, { op });
}

function restUrl(path, owner, extra = '') {
  return `${baseUrl}/notifications${path}?userId=${owner}${extra}`;
}

function tagged(op) {
  return { tags: { op } };
}

function graphql(op, query, variables) {
  return http.post(graphqlUrl, JSON.stringify({ query, variables }), {
    ...jsonHeaders,
    tags: { op },
  });
}

/** The `data` member of a GraphQL answer, or null when the answer is not a JSON object with `data`. */
function gqlData(res) {
  try {
    return res.json().data ?? null;
  } catch {
    return null;
  }
}

/** The ids of the `items` member of a REST page, or null when the body is not a page. */
function pageIds(res) {
  const items = jsonBody(res)?.items;
  return Array.isArray(items) ? items.map(item => item?.id) : null;
}

/** The parsed JSON body of an answer, or null when the body is not JSON, so a bad body fails a check and aborts nothing. */
function jsonBody(res) {
  try {
    return res.json() ?? null;
  } catch {
    return null;
  }
}

function gqlErrorCode(res) {
  try {
    return res.json().errors[0].extensions.code;
  } catch {
    return undefined;
  }
}

const pageFields = 'items { id occurredAt parameters read type } nextCursor';
const pageQuery = `query($userId: String!, $limit: Int!, $cursor: String) {
  notifications(userId: $userId, limit: $limit, cursor: $cursor) { ${pageFields} }
}`;
const unreadQuery = 'query($userId: String!) { unreadNotificationCount(userId: $userId) }';
const markReadMutation =
  'mutation($userId: String!, $id: ID!) { markNotificationRead(userId: $userId, id: $id) }';
const markAllMutation = 'mutation($userId: String!) { markAllNotificationsRead(userId: $userId) }';
const deleteMutation =
  'mutation($userId: String!, $id: ID!) { deleteNotification(userId: $userId, id: $id) }';

/**
 * Waits until the history holds more than one page of unread notifications for the read owner and some for the
 * write owner, so the start of the stack, of the publisher and of the consumer stay out of the measured iterations.
 */
export function setup() {
  for (let attempt = 1; attempt <= readinessAttempts; attempt += 1) {
    const reader = http.get(restUrl('/unread-count', readOwner), { timeout: '1s' });
    const writer = http.get(restUrl('/unread-count', writeOwner), { timeout: '1s' });
    if (
      reader.status === 200 &&
      writer.status === 200 &&
      jsonBody(reader)?.unread > pageLimit &&
      jsonBody(writer)?.unread > 0
    ) {
      return;
    }
    sleep(1);
  }
  throw new Error(
    `the history held no page of ${readOwner} and no notification of ${writeOwner} within ${readinessAttempts} attempts`
  );
}

function readRest() {
  const page = http.get(restUrl('', readOwner, `&limit=${pageLimit}`), tagged('rest_page'));
  verify(page, 'rest_page', 'rest first page is status 200', res => res.status === 200);
  verify(page, 'rest_page', 'rest first page lists notifications', res => {
    const items = jsonBody(res)?.items;
    return Array.isArray(items) && items.length > 0 && items.length <= pageLimit;
  });

  const cursor = page.status === 200 ? jsonBody(page)?.nextCursor : null;
  if (cursor) {
    const next = http.get(
      restUrl('', readOwner, `&limit=${pageLimit}&cursor=${encodeURIComponent(cursor)}`),
      tagged('rest_next_page')
    );
    verify(next, 'rest_next_page', 'rest next page is status 200', res => res.status === 200);
    verify(next, 'rest_next_page', 'rest next page lists notifications', res => {
      return Array.isArray(jsonBody(res)?.items);
    });
  } else {
    skippedOperations.add(1, { op: 'rest_next_page' });
  }

  const unread = http.get(restUrl('/unread-count', readOwner), tagged('rest_unread_count'));
  verify(unread, 'rest_unread_count', 'rest unread count is status 200', res => res.status === 200);
  verify(unread, 'rest_unread_count', 'rest unread count has a number', res => {
    return Number.isInteger(jsonBody(res)?.unread);
  });

  const status = http.get(`${baseUrl}/notifications/status`, tagged('rest_status'));
  verify(status, 'rest_status', 'rest status is status 200', res => res.status === 200);
  verify(status, 'rest_status', 'rest status is ready', res => jsonBody(res)?.state === 'ready');
}

function readGraphql() {
  const variables = { userId: readOwner, limit: pageLimit };
  const page = graphql('gql_page', pageQuery, variables);
  verify(page, 'gql_page', 'gql first page is status 200', res => res.status === 200);
  verify(page, 'gql_page', 'gql first page lists notifications', res => {
    const items = gqlData(res)?.notifications?.items;
    return Array.isArray(items) && items.length > 0 && items.length <= pageLimit;
  });

  const cursor = gqlData(page)?.notifications?.nextCursor;
  if (cursor) {
    const next = graphql('gql_next_page', pageQuery, { ...variables, cursor });
    verify(next, 'gql_next_page', 'gql next page is status 200', res => res.status === 200);
    verify(next, 'gql_next_page', 'gql next page lists notifications', res => {
      return Array.isArray(gqlData(res)?.notifications?.items);
    });
  } else {
    skippedOperations.add(1, { op: 'gql_next_page' });
  }

  const unread = graphql('gql_unread_count', unreadQuery, { userId: readOwner });
  verify(unread, 'gql_unread_count', 'gql unread count is status 200', res => res.status === 200);
  verify(unread, 'gql_unread_count', 'gql unread count has a number', res => {
    return Number.isInteger(gqlData(res)?.unreadNotificationCount);
  });
}

/** The ids of a page of the write owner, newest first; the ids that the mutations of this iteration work on. */
function writeOwnerIds() {
  const page = http.get(restUrl('', writeOwner, `&limit=${pageLimit}`), tagged(mutationSourceOp));
  // A page that is not a 200 is a failed check, which the threshold of the op reports; a 200 page without items is
  // an empty history and skips the mutations silently.
  if (
    !verify(page, mutationSourceOp, 'mutation source page is status 200', res => res.status === 200)
  ) {
    return [];
  }
  // A 200 body that is not a page is a failed check as well, and skips the mutations.
  const ids = pageIds(page);
  verify(page, mutationSourceOp, 'mutation source page lists items', () => ids !== null);
  return ids ?? [];
}

/**
 * Re-reads the page of the write owner after a 404 or a NOT_FOUND and passes only when the id is absent: the id was
 * really deleted by another virtual user. An id that is still listed means the endpoint answered not-found for a
 * notification that exists, which is a failed check. Read notifications stay listed until they are deleted, so the
 * same test serves the mark-read, whose not-found also means that the notification was deleted. The page is the
 * newest `pageLimit` notifications of the owner, which holds the ids of the iteration because the owner keeps about
 * one notification at a time; an old id that scrolled off the page would count as gone.
 */
function confirmedGone(id) {
  const page = http.get(restUrl('', writeOwner, `&limit=${pageLimit}`), tagged(raceVerifyOp));
  return verify(page, raceVerifyOp, 'race verify page is 200 and lacks the id', res => {
    const ids = pageIds(res);
    return res.status === 200 && ids !== null && !ids.includes(id);
  });
}

function markOne(id) {
  const rest = http.put(restUrl(`/${id}/read`, writeOwner), null, tagged('rest_mark_read'));
  const restGone = rest.status === 404 && confirmedGone(id);
  if (restGone) {
    markReadNotFound.add(1, { op: 'rest_mark_read' });
  }
  if (rest.status === 204) {
    mutationApplied.add(1, { op: 'rest_mark_read' });
  }
  verify(rest, 'rest_mark_read', 'rest mark read is status 204 or a confirmed 404', res => {
    return res.status === 204 || restGone;
  });
  // The same id is read twice on purpose: marking a notification that is read already succeeds.
  const gql = graphql('gql_mark_read', markReadMutation, { userId: writeOwner, id });
  const gqlGone = gqlErrorCode(gql) === 'NOT_FOUND' && confirmedGone(id);
  const applied = gql.status === 200 && gqlData(gql)?.markNotificationRead === true;
  if (gqlGone) {
    markReadNotFound.add(1, { op: 'gql_mark_read' });
  }
  if (applied) {
    mutationApplied.add(1, { op: 'gql_mark_read' });
  }
  verify(gql, 'gql_mark_read', 'gql mark read is true or a confirmed not found', res => {
    return res.status === 200 && (applied || gqlGone);
  });
}

function deleteOneRest(id) {
  const res = http.del(restUrl(`/${id}`, writeOwner), null, tagged('rest_delete'));
  const gone = res.status === 404 && confirmedGone(id);
  if (gone) {
    deleteNotFound.add(1, { op: 'rest_delete' });
  }
  if (res.status === 204) {
    mutationApplied.add(1, { op: 'rest_delete' });
  }
  verify(res, 'rest_delete', 'rest delete is status 204 or a confirmed 404', r => {
    return r.status === 204 || gone;
  });
}

function deleteOneGraphql(id) {
  const res = graphql('gql_delete', deleteMutation, { userId: writeOwner, id });
  const gone = gqlErrorCode(res) === 'NOT_FOUND' && confirmedGone(id);
  const applied = res.status === 200 && gqlData(res)?.deleteNotification === true;
  if (gone) {
    deleteNotFound.add(1, { op: 'gql_delete' });
  }
  if (applied) {
    mutationApplied.add(1, { op: 'gql_delete' });
  }
  verify(res, 'gql_delete', 'gql delete is true or a confirmed not found', r => {
    return r.status === 200 && (applied || gone);
  });
}

function markAll() {
  const rest = http.post(restUrl('/mark-all-read', writeOwner), null, tagged('rest_mark_all_read'));
  verify(rest, 'rest_mark_all_read', 'rest mark all read is status 204', res => res.status === 204);
  const gql = graphql('gql_mark_all_read', markAllMutation, { userId: writeOwner });
  verify(gql, 'gql_mark_all_read', 'gql mark all read is status 200', res => res.status === 200);
  verify(gql, 'gql_mark_all_read', 'gql mark all read is true', res => {
    return gqlData(res)?.markAllNotificationsRead === true;
  });
}

function mutate() {
  const ids = writeOwnerIds();
  if (ids.length === 0) {
    // Deletes of other VUs emptied the write owner's history faster than the publisher refills it.
    skippedOperations.add(4, { op: 'mutation' });
  } else {
    markOne(ids[ids.length - 1]);
    if (ids.length > 1) {
      deleteOneRest(ids[0]);
      deleteOneGraphql(ids[1]);
    } else if (__ITER % 2 === 0) {
      // Only one id: REST and GraphQL take turns (by iteration number) so both deletes get comparable samples.
      deleteOneRest(ids[0]);
      skippedOperations.add(1, { op: 'gql_delete' });
    } else {
      deleteOneGraphql(ids[0]);
      skippedOperations.add(1, { op: 'rest_delete' });
    }
  }
  markAll();
}

export default function history() {
  readRest();
  readGraphql();
  mutate();
}

function formatMs(value) {
  return typeof value === 'number' ? value.toFixed(2).padStart(9) : '        -';
}

/**
 * Prints a table of p50, p95 and p99 per operation and profile, then the failed thresholds and checks, instead of
 * the default end-of-test summary. The exit code of k6 does not depend on it.
 */
export function handleSummary(data) {
  const lines = [
    'history: request duration per operation (milliseconds)',
    `${'operation'.padEnd(20)}${'profile'.padEnd(9)}${'p50'.padStart(9)}${'p95'.padStart(9)}${'p99'.padStart(9)}${'budget'.padStart(8)}`,
  ];
  profiles.forEach(profile => {
    operations.forEach(op => {
      const trend = data.metrics[`http_req_duration{op:${op},test_type:${profile}}`];
      if (!trend) {
        return;
      }
      const values = trend.values;
      lines.push(
        `${op.padEnd(20)}${profile.padEnd(9)}${formatMs(values.med)}${formatMs(values['p(95)'])}${formatMs(values['p(99)'])}${String(scenarioConfig[profile].threshold).padStart(8)}`
      );
    });
  });

  const failed = Object.entries(data.metrics)
    .filter(([, metric]) => metric.thresholds && Object.values(metric.thresholds).some(t => !t.ok))
    .map(([name]) => name);
  lines.push('', `thresholds crossed: ${failed.length === 0 ? 'none' : failed.join(', ')}`);

  const checks = data.metrics.checks?.values;
  if (checks) {
    lines.push(`checks: ${checks.passes} passed, ${checks.fails} failed`);
  }
  ['history_delete_not_found', 'history_mark_read_not_found', 'history_operations_skipped'].forEach(
    name => {
      lines.push(`${name}: ${data.metrics[name] ? data.metrics[name].values.count : 0}`);
    }
  );
  profiles.forEach(profile => {
    idOperations.forEach(op => {
      const applied = data.metrics[`history_mutation_applied{op:${op},test_type:${profile}}`];
      if (applied) {
        lines.push(
          `history_mutation_applied{op:${op},test_type:${profile}}: ${applied.values.count}`
        );
      }
    });
  });
  lines.push(`dropped_iterations: ${data.metrics.dropped_iterations?.values.count ?? 0}`);

  return { stdout: `${lines.join('\n')}\n` };
}
