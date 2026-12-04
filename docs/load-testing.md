# Load testing

The load-test kit is in `tests/Load`. It runs [K6](https://k6.io) from the pinned image `grafana/k6` (nothing is built) against the production image of the service. This document describes the profiles, the budgets and the rule that derives them, how to add a scenario, the isolated environment the runs use, and the Kubernetes Job that runs a scenario against the service in a cluster.

## Profiles

Each scenario runs up to four profiles. The settings of every profile are declared per endpoint in `tests/Load/config.json.dist`.

| Profile | Shape | Requests per second | Virtual users | Duration | Where it runs |
| --- | --- | --- | --- | --- | --- |
| `smoke` | constant arrival rate | 10 | 5 | 10 seconds | every pull request and every push to `main` (`make smoke-load-tests`) |
| `average` | ramp up, plateau, ramp down | peak 25 | 25 | 3 seconds rise, 10 seconds plateau, 3 seconds fall | on demand (`make average-load-tests`) |
| `stress` | ramp up, plateau, ramp down | peak 150 | 150 | 3 seconds rise, 10 seconds plateau, 3 seconds fall | on demand (`make stress-load-tests`) |
| `spike` | ramp up, ramp down | peak 200 | 200 | 5 seconds rise, 5 seconds fall | on demand (`make spike-load-tests`) |

`make load-tests` runs all four profiles one after the other, with the pause `delayBetweenScenarios` (60 seconds) between them. Only the smoke profile runs in a pipeline. The table gives the profiles of the `health` scenario; the `subscriptions` scenario has its own (see [The subscriptions scenario](#the-subscriptions-scenario)). The runners take the scenarios in sorted order, `health`, `history` then `subscriptions`; their smoke profiles take about 15, 15 and 20 seconds once the environment is up (the `history` figure is an estimate from its 10 seconds of load, not a measurement).

A run fails when the p99 of the request duration of a profile exceeds its budget, or when the success rate of its checks is not above 99%; the `history` scenario also fails when the success rate of the checks of any one of its operations is not above 99%; the `subscriptions` scenario also fails when the p99 of its delivery latency exceeds its `deliveryThreshold`, and the `history` scenario fails its setup when, after 45 attempts, `load-user-a` holds no more than 10 notifications or `load-user-b` holds none. The runners fail with `Error: No load test scenarios found.` when `tests/Load/scripts` holds no scenario.

## Budgets

`threshold` in `tests/Load/config.json.dist` is the p99 budget in milliseconds. It must be a positive number; any other value is rejected with `Invalid threshold value` before the run starts. A local `tests/Load/config.json` (git-ignored) overrides the file, and the variables `API_HOST` and `API_PORT` override the target.

The budgets of the `health` scenario (`GET /api/health`, checked for status 204):

| Profile | Budget (p99, milliseconds) | Ceiling (milliseconds) | Where the budget comes from |
| --- | --- | --- | --- |
| `smoke` | 50 | 500 | the floor of the budget rule: 3 x 1.17 ms (worst p99 of three local runs, 2026-11-22) and 3 x 7.25 ms (4-vCPU GitHub-hosted runner, 2026-11-11) are both below 50 ms |
| `average` | 50 | 200 | the floor of the budget rule: 3 x 1.00 ms (worst p99 of three local runs, 2026-11-22) = 3.00 ms, rounded up to 10 ms |
| `stress` | 50 | 1000 | the floor of the budget rule: 3 x 1.29 ms (worst p99 of three local runs, 2026-11-22) = 3.87 ms, rounded up to 10 ms |
| `spike` | 50 | 5000 | the floor of the budget rule: 3 x 0.89 ms (worst p99 of three local runs, 2026-11-22) = 2.67 ms, rounded up to 10 ms |

**The measurements of 2026-11-22.** Since the removal of PostgreSQL and of SQS ([ADR 0023](adr/0023-sqs-is-removed.md)) a health request no longer calls SQS or LocalStack, nor any other backing service: it reads in-memory state only (the cache and event-stream checks run in memory), so the scenario measures the service itself. Before this change the health scenario collapsed at about 200 to 400 requests per second, and the stress and spike profiles of the `subscriptions` scenario failed with `Too many open files (os error 24)`, because the soft `nofile` limit of the service container was 1024 and every held subscriber holds one socket. The service of `docker-compose.prod.yml` now sets `nofile` to 1048576 (soft and hard), and both failures are gone. The budgets of both scenarios were then derived from three consecutive runs of `make load-tests BUILD_IMAGE=0` on the production image of the branch, on a local 4-core, 8-thread Intel Core i7-1165G7 laptop with Docker 29.10: every check passed in every run (`health` 3373, 3374 and 3373 checks; `subscriptions` 12040, 12040 and 12035 checks), and every p99 is in the table under [Measured values](#measured-values). The maintainer chose to derive the budgets from these local measurements instead of waiting for hosted-runner measurements of the larger profiles, and kept the floor of 50 ms. Every `health` p99 stayed below 1.3 ms, so all four `health` budgets are the floor of 50 ms.

**The earlier measurements.** When the measurements of 2026-11-11 were taken, each health request made one `SELECT 1` and one `ListQueues` call to LocalStack. The smoke profile ran on a 4-vCPU GitHub-hosted runner in the job `Smoke load tests` of commit `db7fe08` (2026-11-11): p99 7.25 ms, 101 of 101 checks passed. The rule gives 3 x 7.25 = 21.75 ms, rounded up to 30 ms, raised to the floor of 50 ms, so the smoke budget is 50 ms. A second hosted run, job `Smoke load tests` of commit `14d0d18` on the same day, measured a p99 of 6.45 ms with 101 of 101 checks: the rule gives 3 x 6.45 = 19.35 ms, rounded up to 20 ms, raised to the floor of 50 ms, so the budget stays 50 ms. CI runs the smoke profile only. The average, stress and spike profiles run in no pipeline (each of them, and `make load-tests`, was run locally on 2026-11-11; see the table below), so they had no hosted-runner measurement and stayed at their ceilings until the measurements of 2026-11-22; their local measurements are in the table below and are not hosted-runner values. On that machine, while other work shared it, a second stress run measured 1.48 s and failed the 1000 ms budget (load average 9.3), and one smoke run during a concurrent container compile measured 66.41 ms and failed the 50 ms budget (load average 11); every other local run stayed within its budget. The budgets and ceilings were not changed then, because the rule used the hosted-runner value only; a busy developer machine can fail `make smoke-load-tests`.

The four budget values are protected configuration: changing one needs the label `approved-config-change` on the pull request. The rest of the file changes freely. The success-rate threshold of the checks (above 99%) lives in `tests/Load/utils/thresholdsBuilder.js`, which is a protected file in its entirety.

### The budget rule

Each budget is three times the measured p99, rounded up to a multiple of 10 milliseconds, and it is not below 50 milliseconds (so that machine and runner noise does not fail the gate) and not above its ceiling. The measured p99 is the worst of the p99 values of three consecutive local runs of the production image (`make load-tests BUILD_IMAGE=0`) and of the p99 values measured on a 4-vCPU GitHub-hosted runner, where one exists:

```text
budget = min(ceiling, max(50, 3 x worst measured p99 rounded up to 10))
```

Ceilings: smoke 500 ms, average 200 ms, stress 1000 ms, spike 5000 ms for the request budgets `threshold` of both scenarios (the PHP template used 9000 ms for smoke), and 2000 ms for every `deliveryThreshold` of the `subscriptions` scenario.

Procedure:

1. Run `make load-tests BUILD_IMAGE=0` three times in a row on the production image of the change, on a machine that runs nothing else, and read the p99 of every profile from the end-of-run summaries or from the dashboards in `tests/Load/results/`. Every check must pass in every run. For the smoke profile, also read the p99 of the hosted runner from the job log or from the `load-test-results` artifact.
2. Take the worst p99 of each profile, compute the budget with the rule and record every measurement, its date and the budget in the table below. Add rows; never overwrite old ones.
3. Change the budgets in `tests/Load/config.json.dist` in a pull request with the label `approved-config-change`.
4. The average, stress and spike profiles run in no pipeline, so their budgets come from the local runs until a maintainer measures them on comparable hardware (the nodes of the cluster, measured with [the Kubernetes Job](#the-kubernetes-job)) and applies the same rule.

## The subscriptions scenario

`tests/Load/scripts/subscriptions.js` loads the event stream: it holds SSE, GraphQL and WebSocket subscribers of the event type `load.test` while a publisher of the load-test stack writes events of that type to the topic, and it measures how long an event takes from the publisher to a subscriber.

**The publisher.** The service has no publishing route and no Rust code publishes. The service `load-test-publisher` of `docker-compose.load_test.override.yml` uses the image of the broker: it waits until `/opt/kafka/bin/kafka-topics.sh --describe --topic notifications` succeeds, then pipes one envelope every 100 milliseconds (about 10 events per second, fixed in the stack and not driven by the profile) into one `/opt/kafka/bin/kafka-console-producer.sh` with `linger.ms=0` and `acks=all`. Each envelope has a new `id`, the type `load.test`, the current time as `occurredAt` and the data `{"sentAtMs":<epoch milliseconds>}`; one envelope in three has no scope, the others alternate between the `userId` `load-user-a` and `load-user-b`, and their data repeats it as `"owner"`. Only the isolated load-test project runs it, never the development stack.

**One iteration.** `setup` asks `GET /api/events/status` once a second until `state` is `ready` and `windowLast` is not `null` (the node holds at least one event of the publisher), so the start of the stack and the JVM starts of the publisher stay out of the measured iterations; it fails the run after 25 attempts. Each iteration then:

1. requests the catalog `GET /api/event-types` and checks status 200; this request alone carries the profile's `test_type` tag, so it alone is measured against the p99 budget `threshold`;
2. holds one WebSocket subscriber (`k6/websockets`, `/api/events/ws?types=load.test`), one SSE subscriber (`http.asyncRequest` on `/api/events/stream?types=load.test` with the time-out `hold`) one scoped SSE subscriber (`/api/events/stream?types=load.test&userId=load-user-a`, held like the SSE one) and one GraphQL subscriber (`http.asyncRequest` with a POST on `/api/graphql`, the headers `Accept: text/event-stream` and `Content-Type: application/json`, the body `{"query":"subscription { events(types: [\"load.test\"]) { id type data } }"}` and the time-out `hold`) for `hold` seconds, then closes the WebSocket while the SSE and GraphQL requests end by their own time-outs;
3. checks that the WebSocket opened (the open event follows the server's 101 answer only), that it received at least one event, that the held SSE response received at least one event (its body holds a frame `event: load.test`), and that the held GraphQL response received at least one subscription result (its body holds a block `event: next` whose `data:` line is a result `{"data":{"events":{...}}}` of the type `load.test`; only the blocks ended by a blank line are read, because the time-out can cut the last one short), and that the held scoped SSE response received an event and none whose data has the `owner` `load-user-b`;
4. records, for every WebSocket frame, `Date.now() - data.data.sentAtMs` (`data` is the event object of the frame) in the trend `event_delivery_latency`.

A profile starts `rps` iterations per second and each one lasts `hold` seconds, so once it has ramped up it holds `rps` x `hold` subscribers of each kind: 10 x 5 = 50 SSE, 50 scoped SSE, 50 GraphQL and 50 WebSocket subscribers in the smoke profile (`GET /api/events/status` reports `subscribers` 200 then: each GraphQL subscription registers one subscriber of the node, like the other two kinds). `vus` leaves room above the number of iterations held at once, since one virtual user holds the four subscribers of its iteration. The SSE and GraphQL requests carry the tag `test_type:held_subscription` instead of the profile's, so their held durations never enter the p99 budget of the catalog; the GraphQL request is named `POST /api/graphql (subscription)` in the output.

**Which form of the SSE check the scenario uses, and why.** An SSE response never ends by itself, so the held request always ends by its K6 time-out. Before the scenario was written, one `http.asyncRequest` with `timeout: '3s'` was sent against the SSE route of a running service while events were written to its topic, with the pinned image `grafana/k6:2.3.0` (2026-11-15): K6 answered status 0, the error `request timeout` (code 1050) and the body received before the time-out (4 676 bytes, 28 frames). Because the pinned K6 returns that body, the scenario uses the direct form: the held SSE response must have received at least one event. The fallback form, which counts `subscribers` in `GET /api/events/status` while the SSE requests are held and measures delivery on the WebSocket only, is not used; it becomes the check if a later K6 stops returning the body of a request ended by its own time-out. Delivery latency is measured on the WebSocket in both forms.

**Which form of the GraphQL check the scenario uses, and why.** The GraphQL subscriber is held the same way as the SSE subscriber: its response is an event stream that never ends by itself, so its `http.asyncRequest` also ends by its own K6 time-out. What K6 returns for such a request does not depend on the route, and the probe above showed that the pinned K6 returns the body received before the time-out, so the scenario uses the direct form for the GraphQL subscriber too: the held GraphQL response must have received at least one `event: next` whose data carries the type `load.test`. The fallback form is the same as for SSE, the count of `subscribers` in `GET /api/events/status` while the requests are held, and it becomes the check of both subscribers if a later K6 stops returning that body. The GraphQL subscriber is not used for the delivery latency, which the WebSocket measures.

**What the output shows.** Every held SSE and GraphQL request ends with K6's warning `Request Failed error="request timeout"` and counts in `http_req_failed` (about two thirds of the scenario's HTTP requests: of the four requests of an iteration, only the catalog ends by itself). Both are expected and fail nothing: the success of the SSE and of the GraphQL subscriber is its check on the body.

**Configuration.** `endpoints.subscriptions` in `tests/Load/config.json.dist` declares the four profiles in the shapes of the table under [Profiles](#profiles), each with two fields that only this scenario reads: `deliveryThreshold`, the p99 budget of `event_delivery_latency` in milliseconds (a positive number; any other value is rejected with `Invalid deliveryThreshold value` before the run starts), and `hold`, the seconds each iteration holds its three subscribers.

| Profile | `rps` | `vus` | Duration (seconds) | `hold` (seconds) | Subscribers of each kind once ramped up | Catalog budget `threshold` (p99, milliseconds) | `deliveryThreshold` (p99, milliseconds) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `smoke` | 10 | 60 | 10 | 5 | 50 | 50 | 50 |
| `average` | 20 | 120 | 3 rise, 10 plateau, 3 fall | 5 | 100 | 50 | 130 |
| `stress` | 100 | 600 | 3 rise, 10 plateau, 3 fall | 5 | 500 | 240 | 310 |
| `spike` | 150 | 800 | 5 rise, 5 fall | 5 | about 560 at the peak | 650 | 830 |

Both numbers are budgets derived with the [budget rule](#the-budget-rule) from the worst p99 of the three local runs of 2026-11-22 (no hosted-runner measurement of this scenario exists yet):

| Profile | Worst catalog p99 (ms) | Catalog budget (ms) | Worst delivery p99 (ms) | Delivery budget (ms) |
| --- | --- | --- | --- | --- |
| `smoke` | 1.14 | 50 (3 x 1.14 = 3.42, rounded up to 10, floor 50) | 10 | 50 (3 x 10 = 30, floor 50) |
| `average` | 7.54 | 50 (3 x 7.54 = 22.62, rounded up to 30, floor 50) | 42 | 130 (3 x 42 = 126, rounded up to 130) |
| `stress` | 77.35 | 240 (3 x 77.35 = 232.05, rounded up to 240) | 102 | 310 (3 x 102 = 306, rounded up to 310) |
| `spike` | 213.98 | 650 (3 x 213.98 = 641.94, rounded up to 650) | 275 | 830 (3 x 275 = 825, rounded up to 830) |

The catalog ceilings are those of the `health` scenario; the delivery ceiling of 2 000 milliseconds is the one the requirement sets for the smoke profile, used for every profile because the event rate of the publisher does not change with the profile. No budget reaches its ceiling. The stress and spike p99 values vary much more between runs than the others (catalog stress 9.08 to 77.35 ms, spike 6.40 to 213.98 ms), so their budgets carry the worst run. The delivery interval includes the console producer, the broker, the service's read of the topic and the WebSocket write, so it can neither prove nor disprove the fan-out design target of the service. Unlike the four `health` budgets, the values of this entry are not protected configuration; like them, they are never raised to make a failing run pass, and a change of a budget records its measurement in the table below.

## The history scenario

`tests/Load/scripts/history.js` loads every operation of the notification history ([`notification-history.md`](notification-history.md)) over REST and over GraphQL, and measures each one under its own `op` tag. Every iteration sends these requests, in this order:

| `op` tag | Request | Owner | Check |
| --- | --- | --- | --- |
| `rest_page` | `GET /api/notifications?limit=10` | `load-user-a` | 200, 1 to 10 items |
| `rest_next_page` | the same with the `nextCursor` of the first page | `load-user-a` | 200, a list |
| `rest_unread_count` | `GET /api/notifications/unread-count` | `load-user-a` | 200, a whole number |
| `rest_status` | `GET /api/notifications/status` | none | 200, `state` is `ready` |
| `gql_page` | the `notifications` query, first page | `load-user-a` | 200, a list of 1 to 10 items |
| `gql_next_page` | the same query with the `nextCursor` of the first page | `load-user-a` | 200, a list |
| `gql_unread_count` | the `unreadNotificationCount` query | `load-user-a` | 200, a whole number |
| `rest_mark_read` | `PUT /api/notifications/{id}/read` | `load-user-b` | 204 or 404 |
| `gql_mark_read` | the `markNotificationRead` mutation | `load-user-b` | `true` or the error code `NOT_FOUND` |
| `rest_delete` | `DELETE /api/notifications/{id}` | `load-user-b` | 204 or 404 |
| `gql_delete` | the `deleteNotification` mutation | `load-user-b` | `true` or the error code `NOT_FOUND` |
| `rest_mark_all_read` | `POST /api/notifications/mark-all-read` | `load-user-b` | 204 |
| `gql_mark_all_read` | the `markAllNotificationsRead` mutation | `load-user-b` | `true` |

The first page has 10 items (`pageLimit` in the script) so that a next page exists as soon as the owner holds 11 notifications; an iteration whose first page has no `nextCursor` skips the two next-page requests. GraphQL requests are `POST /api/graphql` with variables. The mutations take their ids from a page of `load-user-b` that the iteration reads first (tag `mutation_source_page`, covered by the budget of the profile and by a correctness threshold, but not reported by operation in the latency table): the oldest id is marked read twice (REST, then GraphQL; marking a read notification succeeds), and the two newest are deleted, one over REST and one over GraphQL. A delete that finds its notification gone because another virtual user deleted it first (404, or `NOT_FOUND`) is not a failed check once the re-read page confirms that the id is absent; it is then counted in `history_delete_not_found`. A mark-read has the same race, because another virtual user can delete the id between the page read and the mark-read (under stress this failed a check about once in a thousand): its 404 or `NOT_FOUND` is not a failed check either, after the same confirmation, and is counted in `history_mark_read_not_found`. A page that is not a 200 is a failed check of `mutation_source_page` (so a 503 of the history cannot pass for an empty page) and skips the mutations; a 200 page without items is an empty history and skips them silently. When `load-user-b` has no notification left, the mutations that need an id are skipped and counted in `history_operations_skipped`, so the measured delete count is limited by the publisher's rate for that owner (about 3 notifications per second), not by the profile. When the page holds only one id, which is the usual case when the page is not empty (30 of 37 such pages at smoke, 61 of 67 at stress), because `load-user-b` holds at most about one notification at a time, REST and GraphQL take turns by the iteration number (`__ITER`): an even iteration deletes over REST and an odd one over GraphQL, and the other delete is skipped and counted. The publisher and the budgets did not change.

**The data.** The publisher of the load-test stack writes an event of type `load.test` every 100 ms, a third of them for `load-user-a` and a third for `load-user-b`. The stack lets the history keep that type (`HISTORY_EVENT_TYPES=load.test:owner` in `docker-compose.load_test.override.yml`), and the service waits for the three Valkey nodes of the stack to be healthy before it starts. The reads use `load-user-a` and the mutations use `load-user-b`, so a delete or a mark-all-read never empties the pages that the reads need and the mutations never interfere with the reads. The `setup` function of the scenario asks the unread counts once a second, up to 45 times, until `load-user-a` holds more than one page (more than 10) and `load-user-b` holds at least one, so that the start of the stack and of the consumer stay out of the measured iterations; it fails the run when they stay short. An iteration sends 10 requests when the page of the write owner is empty (the usual case: 64 of 101 iterations at smoke, 1232 of 1299 at stress), 13 when it holds one notification and 14 when it holds two or more, plus one `race_verify` re-read for each not-found answer of a mark-read or a delete, so at most 18; the r4 runs averaged 10.2 to 11.2 requests per iteration, so the same `rps` loads the service about five times harder than the first version of the scenario did (two requests); a profile whose `vus` cannot keep up reports dropped iterations.

**Configuration.** `endpoints.history` in `tests/Load/config.json.dist` declares the four profiles in the shapes of the table under [Profiles](#profiles), with the request budget `threshold` only (the p99 of every request of the scenario, in milliseconds):

| Profile | `rps` | `vus` | Duration (seconds) | Budget `threshold` (p99, milliseconds) |
| --- | --- | --- | --- | --- |
| `smoke` | 10 | 5 | 10 | 100 |
| `average` | 25 | 25 | 3 rise, 10 plateau, 3 fall | 100 |
| `stress` | 100 | 100 | 3 rise, 10 plateau, 3 fall | 250 |
| `spike` | 150 | 150 | 5 rise, 5 fall | 500 |

**The correctness thresholds.** Every check of the scenario carries the `op` tag of its request (`check(res, {...}, { op })`), the reads included, and the checks of the page that feeds the mutations carry `mutation_source_page`. For every selected profile and for each of the 13 operations, `mutation_source_page` and `race_verify` the script adds the threshold `checks{op:<op>,test_type:<profile>}: rate>0.99`, next to the p99 latency threshold of the operation. The aggregate `checks` threshold alone could hide an operation that fails every time: 41 REST deletes that all fail with a 500 among the 24913 checks of the stress run still leave 99.84%. The bar is the one of the aggregate (`rate>0.99`, as in `thresholdsBuilder.js`) and not `rate==1`: an operation with more than 100 checks may lose fewer than one in a hundred, and an operation with 100 or fewer (the deletes and the mark-reads have 20 to 67 samples in every profile) cannot lose any, so the bar is as strict as the sample allows, while a transient failure among thousands of checks of a busy profile does not fail the run on its own. A 404 or `NOT_FOUND` on a mark-read or a delete passes only when the page of `load-user-b` confirms it: the script then reads that page again (the same request as the mutation source page, tagged `race_verify`, with its own `checks{op:race_verify,...}: rate>0.99` threshold and kept out of the latency table like `mutation_source_page`), and the check passes, and the race counter is incremented, only when the id is absent from the page. An id that is still listed fails the check of the operation and of `race_verify`; read notifications stay listed until they are deleted, so the same test serves the mark-read, whose not-found also means that the notification was deleted. The page holds the newest 10 notifications of the owner, which covers the ids of an iteration because the owner keeps about one at a time. Not-found answers alone cannot satisfy the scenario either: every applied mutation (a 204 or `true`) increments `history_mutation_applied`, tagged with the `op`, and for each of `rest_mark_read`, `gql_mark_read`, `rest_delete` and `gql_delete` the script adds `history_mutation_applied{op:<op>,test_type:<profile>}: count>0`, so an endpoint that answered 404 for ids that exist fails the run. No profile legitimately gets 0 applied mutations of an op in the measured runs (the smallest count was 14, `gql_delete` at spike, see the table below), but a profile in which `load-user-b` is emptied faster than the publisher refills it would fail that threshold, which is the intended signal. The scenario parses every body with a guarded helper (`jsonBody`, like `gqlData`), so an unexpected body fails its check instead of aborting the iteration. An operation that sent no request in a run has no check, and k6 2.3.0 evaluates the rate of a sub-metric without samples as passing, so a skipped operation does not fail its threshold (verified with the pinned k6 image). The thresholds are built in `history.js`, as the latency ones are; `tests/Load/utils/thresholdsBuilder.js` is unchanged.

**The summary.** The script's `handleSummary` replaces the default end-of-test summary with a table of p50, p95 and p99 (milliseconds) and the budget per `op` tag and profile, then lists the crossed thresholds (latency and correctness), the number of passed and failed checks, `history_delete_not_found`, `history_mark_read_not_found`, `history_operations_skipped`, `history_mutation_applied` per id-taking `op` and profile, and `dropped_iterations` (0 when the metric is absent). It changes neither the exit code nor the HTML dashboard of the runners. The percentiles come from `--summary-trend-stats` (the runners pass `avg,min,med,max,p(95),p(99)`); an operation that sent no request in the run still has a row, with 0.00 for p50, p95 and p99, and its per-`op` threshold passes (k6 2.3.0 keeps the sub-metric of a threshold without samples in the summary data and gives every statistic of it the value 0).

**Running one profile.** `make smoke-load-tests` (or `average-`, `stress-`, `spike-load-tests`) runs it with the compose load stack. Against a service that already runs, set `API_HOST` and `API_PORT` (they override `apiHost` and `apiPort` of the config), for example `API_HOST=localhost API_PORT=8081 tests/Load/execute-load-test.sh history true false false false` (the four booleans select smoke, average, stress and spike); that service needs `HISTORY_EVENT_TYPES=load.test:owner` and a publisher that writes for `load-user-a` and `load-user-b`.

**The measurements of 2026-12-04.** One run of each profile with the committed script (after the confirmation of not-found answers, the `history_mutation_applied` counter and the guarded JSON parsing; run r4), on the production image, on one 4-vCPU, 15 GB machine that also ran k6, Valkey (three masters), Kafka and the publisher, everything on the one box and all traffic over loopback, with a fresh stack for every profile and 60 seconds between profiles. The stack differed from `make load-tests BUILD_IMAGE=0` in three ways, none of which reaches the measured path: the image was built from a scratch copy of the `Dockerfile` that adds the CA of the sandbox's HTTPS proxy to the build stages only (the final distroless stage, and so the service, is unchanged); a scratch compose override lowered the `nofile` limit of the app container from 1048576 (`docker-compose.yml`) to 20000, the sandbox maximum, far above what 150 virtual users need; and each profile ran on its own fresh stack through a copy of `execute-load-test.sh` that adds `--out json`, instead of the four profiles in one `make load-tests`. The request counts and percentiles come from the point stream of `k6 --out json` (milliseconds, the p50, p95 and p99 of `http_req_duration` per `op` tag). Every profile dropped 0 iterations, passed every check (2037 at smoke, 6344 at average, 24913 at stress, 14420 at spike; 0 failed, so every correctness threshold held, the `race_verify` ones included, and every `history_mutation_applied` threshold held) and crossed no threshold. The budgets are smoke 100, average 100, stress 250 and spike 500 ms, at 10, 25, 100 and 150 iterations per second; the highest p99 of each profile was 10.13 ms (`rest_mark_all_read`), 9.27 ms (`gql_mark_read`), 25.50 ms (`rest_mark_read`) and 25.90 ms (`gql_delete`). The not-found counters now count only the answers that the re-read page confirmed (the stress and spike runs re-read the page 25 and 30 times, and every one of those checks passed). The counters were:

| Profile | Iterations | `history_delete_not_found` | `history_mark_read_not_found` | `history_operations_skipped` | `dropped_iterations` |
| --- | --- | --- | --- | --- | --- |
| `smoke` | 101 | 0 | 0 | 286 | 0 |
| `average` | 325 | 0 | 0 | 1131 | 0 |
| `stress` | 1299 | 14 | 11 | 4989 | 0 |
| `spike` | 749 | 17 | 13 | 2837 | 0 |

`history_mutation_applied` per `op` (a 204 or `true`; each count is above 0, as its threshold requires):

| Profile | `rest_mark_read` | `gql_mark_read` | `rest_delete` | `gql_delete` |
| --- | --- | --- | --- | --- |
| `smoke` | 37 | 37 | 21 | 23 |
| `average` | 53 | 53 | 34 | 29 |
| `stress` | 64 | 59 | 34 | 25 |
| `spike` | 47 | 42 | 26 | 14 |

The reads, the status and the first-page requests are measured by 101 to 1299 samples per profile; the mutations that need an id (`*_mark_read`, `*_delete`) have 20 to 67, because the publisher feeds `load-user-b` about 3 notifications per second, so a percentile of those rows rests on few samples (the p99 of a row with 20 to 67 samples is close to its maximum). Table cells are `reqs / p50 / p95 / p99`, one group of columns per profile:

| `op` tag | smoke reqs | smoke p50 | smoke p95 | smoke p99 | average reqs | average p50 | average p95 | average p99 | stress reqs | stress p50 | stress p95 | stress p99 | spike reqs | spike p50 | spike p95 | spike p99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `rest_page` | 101 | 1.29 | 2.82 | 3.88 | 325 | 1.04 | 2.09 | 3.94 | 1299 | 0.84 | 3.40 | 7.73 | 749 | 1.20 | 6.73 | 15.94 |
| `rest_next_page` | 101 | 0.83 | 1.66 | 2.97 | 325 | 0.76 | 1.98 | 3.39 | 1299 | 0.71 | 2.51 | 6.57 | 749 | 1.01 | 4.46 | 8.54 |
| `rest_unread_count` | 101 | 0.61 | 1.24 | 2.31 | 325 | 0.59 | 1.97 | 4.25 | 1299 | 0.53 | 2.02 | 5.93 | 749 | 0.82 | 3.84 | 6.82 |
| `rest_status` | 101 | 0.37 | 0.64 | 1.32 | 325 | 0.34 | 0.61 | 2.11 | 1299 | 0.31 | 0.97 | 3.75 | 749 | 0.42 | 2.19 | 5.22 |
| `rest_mark_read` | 37 | 2.52 | 5.55 | 6.77 | 53 | 2.09 | 4.93 | 7.08 | 67 | 2.06 | 13.19 | 25.50 | 51 | 3.85 | 15.53 | 25.12 |
| `rest_mark_all_read` | 101 | 2.23 | 6.72 | 10.13 | 325 | 1.79 | 4.85 | 7.16 | 1299 | 1.55 | 7.82 | 16.45 | 749 | 3.85 | 16.22 | 25.39 |
| `rest_delete` | 21 | 2.36 | 5.49 | 7.00 | 34 | 2.33 | 4.99 | 6.59 | 41 | 2.07 | 4.33 | 18.31 | 37 | 4.31 | 10.06 | 12.61 |
| `gql_page` | 101 | 0.93 | 1.99 | 4.57 | 325 | 0.95 | 1.64 | 2.87 | 1299 | 0.82 | 2.36 | 4.15 | 749 | 1.12 | 4.65 | 10.27 |
| `gql_next_page` | 101 | 0.81 | 1.81 | 3.08 | 325 | 0.89 | 2.42 | 3.85 | 1299 | 0.78 | 2.16 | 5.86 | 749 | 1.13 | 4.58 | 8.61 |
| `gql_unread_count` | 101 | 0.64 | 1.58 | 2.44 | 325 | 0.63 | 1.39 | 3.76 | 1299 | 0.59 | 2.00 | 4.16 | 749 | 0.90 | 3.57 | 9.01 |
| `gql_mark_read` | 37 | 2.68 | 7.17 | 7.79 | 53 | 2.31 | 7.41 | 9.27 | 67 | 2.47 | 6.71 | 22.53 | 51 | 4.30 | 9.92 | 11.59 |
| `gql_mark_all_read` | 101 | 2.30 | 7.89 | 9.51 | 325 | 2.11 | 4.90 | 6.87 | 1299 | 2.08 | 8.02 | 12.87 | 749 | 4.26 | 16.11 | 23.21 |
| `gql_delete` | 23 | 3.05 | 8.68 | 9.95 | 29 | 2.44 | 4.83 | 5.28 | 32 | 2.42 | 6.02 | 11.76 | 20 | 3.87 | 16.16 | 25.90 |

**The budgets are not derived yet.** The budget rule asks for the worst of three consecutive runs, and this is one run on a machine shared with the broker and the publisher, so the budgets stay the targets that were set with the scenario (each below the ceilings of the rule: smoke 500 ms, average 200 ms, stress 1000 ms, spike 5000 ms) and every measured p99 is within them (the margin is smallest at smoke, 10.13 of 100 ms). Three consecutive runs like the one above replace them by the rule, and its rows go to the table under [Measured values](#measured-values). Like the budgets of `subscriptions`, they are not protected configuration, and they are never raised to make a failing run pass. One verification run of the smoke profile passed on 2026-12-02 (every check 100%, p99 6.08 ms), but against a debug build of the service run natively with a topic, a database and a publisher of its own, not against the production image; it derives no budget and is not a row of the measured values. No protected budget, threshold or file changed with the scenario.

## Measured values

One row per measurement. Add a row for every new measurement; do not overwrite old rows. Until 2026-11-22 only a hosted-runner row derived a budget and a local row recorded what the profile measured on that machine; since then the rows of three consecutive local runs of the production image derive budgets too (see [The budget rule](#the-budget-rule)). An empty cell means that nothing has been measured yet.

| Scenario | Profile | Environment | Date | Measured p99 (ms) | Budget derived (ms) | Budget in `config.json.dist` (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| `health` | `smoke` | local, 4 vCPU virtual machine, inside `make ci` after a clean clone, production image, `BUILD_IMAGE=0` (details in `docs/operations.md`) | 2026-11-11 | 14.79 | not derived; the rule uses the hosted-runner value | 500 |
| `health` | `smoke` | GitHub-hosted runner, 4 vCPU, `ubuntu-24.04`, job `Smoke load tests` of commit `db7fe08`, production image | 2026-11-11 | 7.25 | 50 (3 x 7.25 = 21.75, rounded up to 30, floor 50) | 50 |
| `health` | `smoke` | GitHub-hosted runner `ubuntu-24.04`, job `Smoke load tests` (job id 130769689140, run 43091554513) of commit `14d0d18`, production image built in the job; that commit still held the budget of 500 ms (101 of 101 checks) | 2026-11-11 | 6.45 | 50 (3 x 6.45 = 19.35, rounded up to 20, floor 50) | 50 |
| `health` | `average` | local, 4 vCPU and 15 GB Linux virtual machine, production image, `BUILD_IMAGE=0`, `make average-load-tests` (324 requests, checks 100%) | 2026-11-11 | 14.34 | not derived; the rule uses the hosted-runner value | 200 |
| `health` | `stress` | local, 4 vCPU and 15 GB Linux virtual machine, production image, `BUILD_IMAGE=0`, `make stress-load-tests` (1949 requests, checks 100%) | 2026-11-11 | 16.71 | not derived; the rule uses the hosted-runner value | 1000 |
| `health` | `spike` | local, 4 vCPU and 15 GB Linux virtual machine, production image, `BUILD_IMAGE=0`, `make spike-load-tests` (999 requests, checks 100%) | 2026-11-11 | 219.98 | not derived; the rule uses the hosted-runner value | 5000 |
| `health` | `smoke` | local, 4 vCPU and 15 GB Linux virtual machine, production image, `BUILD_IMAGE=0`, `make load-tests` (all four profiles in one run, 3374 checks, 100%) | 2026-11-11 | 25.37 | not derived; the rule uses the hosted-runner value | 50 |
| `health` | `average` | local, 4 vCPU and 15 GB Linux virtual machine, production image, `BUILD_IMAGE=0`, `make load-tests` | 2026-11-11 | 19.13 | not derived; the rule uses the hosted-runner value | 200 |
| `health` | `stress` | local, 4 vCPU and 15 GB Linux virtual machine, production image, `BUILD_IMAGE=0`, `make load-tests` | 2026-11-11 | 57.23 | not derived; the rule uses the hosted-runner value | 1000 |
| `health` | `spike` | local, 4 vCPU and 15 GB Linux virtual machine, production image, `BUILD_IMAGE=0`, `make load-tests` | 2026-11-11 | 91.77 | not derived; the rule uses the hosted-runner value | 5000 |
| `health` | `smoke` | local, 4 vCPU and 15 GB Linux virtual machine, production image, `BUILD_IMAGE=0`, `make smoke-load-tests`, three runs on an idle machine (101 checks each, 100%) | 2026-11-11 | 25.88, 23.51, 35.22 | not derived; the rule uses the hosted-runner value | 50 |
| `health` | `smoke` | local, 4 vCPU and 15 GB Linux virtual machine, production image, `BUILD_IMAGE=0`, `make smoke-load-tests`, three runs with all four cores busy (load average 9 to 12; 101 checks each, 100%) | 2026-11-11 | 24.51, 23.71, 30.43 | not derived; the rule uses the hosted-runner value | 50 |
| `health` | `smoke` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make smoke-load-tests`, three runs as the machine was (100 checks each, 100%) | 2026-11-11 | 18.9, 22.55, 16.66 | not derived; the rule uses the hosted-runner value | 50 |
| `health` | `smoke` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make smoke-load-tests`, three runs with four busy loops (100 checks each, 100%) | 2026-11-11 | 33.63, 20.03, 17.66 | not derived; the rule uses the hosted-runner value | 50 |
| `health` | `smoke` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make smoke-load-tests` during a concurrent container compile (load average 11; 100 of 100 checks); **crossed the budget, exit 2** | 2026-11-11 | 66.41 | not derived; the rule uses the hosted-runner value | 50 |
| `health` | `average` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make average-load-tests` (325 of 325 checks) | 2026-11-11 | 32.04 | not derived; the rule uses the hosted-runner value | 200 |
| `health` | `stress` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make stress-load-tests` (load average 9.3; 1873 of 1873 checks, 76 dropped iterations); **crossed the budget, exit 2** | 2026-11-11 | 1480 | not derived; the rule uses the hosted-runner value | 1000 |
| `health` | `spike` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make spike-load-tests` (999 of 999 checks) | 2026-11-11 | 144.85 | not derived; the rule uses the hosted-runner value | 5000 |
| `health` | `smoke` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make load-tests` (all four profiles in one run, 3374 of 3374 checks) | 2026-11-11 | 38.86 | not derived; the rule uses the hosted-runner value | 50 |
| `health` | `average` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make load-tests` | 2026-11-11 | 35.63 | not derived; the rule uses the hosted-runner value | 200 |
| `health` | `stress` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make load-tests` | 2026-11-11 | 399.22 | not derived; the rule uses the hosted-runner value | 1000 |
| `health` | `spike` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work, production image, `BUILD_IMAGE=0`, `make load-tests` | 2026-11-11 | 394.73 | not derived; the rule uses the hosted-runner value | 5000 |
| `subscriptions` | `smoke` | local, 4 vCPU and 15 GB Linux virtual machine shared with other work; **not the production image** (it could not be built on that machine) but a debug build of the service, a topic of its own on the development broker fed by the loop of `load-test-publisher`, and `tests/Load/execute-load-test.sh` called with `API_HOST` and `API_PORT`; two runs (404 and 400 checks, 100%; `subscribers` 100 while the subscribers were held) | 2026-11-15 | catalog 3.19 and 3.65; delivery 8 and 8 | not derived; the rule uses the hosted-runner value | catalog 500, delivery 2000 |
| `health` | `smoke` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, three consecutive runs (3373, 3374 and 3373 checks, 100%) | 2026-11-22 | 1.17, 0.76, 0.82 | 50 (3 x 1.17 = 3.51, rounded up to 10, floor 50) | 50 |
| `health` | `average` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, three consecutive runs (3373, 3374 and 3373 checks, 100%) | 2026-11-22 | 0.92, 0.93, 1.00 | 50 (3 x 1.00 = 3.00, rounded up to 10, floor 50) | 50 |
| `health` | `stress` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, three consecutive runs (3373, 3374 and 3373 checks, 100%) | 2026-11-22 | 0.89, 1.26, 1.29 | 50 (3 x 1.29 = 3.87, rounded up to 10, floor 50) | 50 |
| `health` | `spike` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, three consecutive runs (3373, 3374 and 3373 checks, 100%) | 2026-11-22 | 0.89, 0.86, 0.89 | 50 (3 x 0.89 = 2.67, rounded up to 10, floor 50) | 50 |
| `subscriptions` | `smoke` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, three consecutive runs (12040, 12040 and 12035 checks, 100%) | 2026-11-22 | catalog 1.06, 0.89, 1.14; delivery 7, 4, 10 | catalog 50 (3 x 1.14 = 3.42, rounded up to 10, floor 50), delivery 50 (3 x 10 = 30, floor 50) | catalog 50, delivery 50 |
| `subscriptions` | `average` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, three consecutive runs (12040, 12040 and 12035 checks, 100%) | 2026-11-22 | catalog 1.20, 1.08, 7.54; delivery 6, 6, 42 | catalog 50 (3 x 7.54 = 22.62, rounded up to 30, floor 50), delivery 130 (3 x 42 = 126, rounded up to 130) | catalog 50, delivery 130 |
| `subscriptions` | `stress` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, three consecutive runs (12040, 12040 and 12035 checks, 100%) | 2026-11-22 | catalog 9.08, 77.35, 48.49; delivery 26, 102, 89 | catalog 240 (3 x 77.35 = 232.05, rounded up to 240), delivery 310 (3 x 102 = 306, rounded up to 310) | catalog 240, delivery 310 |
| `subscriptions` | `spike` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, three consecutive runs (12040, 12040 and 12035 checks, 100%) | 2026-11-22 | catalog 213.98, 8.45, 6.40; delivery 275, 36, 27 | catalog 650 (3 x 213.98 = 641.94, rounded up to 650), delivery 830 (3 x 275 = 825, rounded up to 830) | catalog 650, delivery 830 |
| `health` | `smoke` | 4-vCPU GitHub-hosted runner, job `Smoke load tests` of pull request #11 (commit `b3406b5`), every check passed | 2026-11-22 | 1.05 | 50 (3 x 1.05 = 3.15, rounded up to 10, floor 50) | 50 |
| `subscriptions` | `smoke` | 4-vCPU GitHub-hosted runner, job `Smoke load tests` of pull request #11 (commit `b3406b5`), every check passed | 2026-11-22 | catalog 3.32; delivery 12 | catalog 50 (3 x 3.32 = 9.96, rounded up to 10, floor 50), delivery 50 (3 x 12 = 36, rounded up to 40, floor 50) | catalog 50, delivery 50 |
| `health` | `smoke` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, one verification run under the lowered budgets of `tests/Load/config.json.dist` (every check 100%) | 2026-11-22 | 3.75 | not derived; verification run under the lowered budgets | 50 |
| `health` | `average` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, one verification run under the lowered budgets of `tests/Load/config.json.dist` (every check 100%) | 2026-11-22 | 3.83 | not derived; verification run under the lowered budgets | 50 |
| `health` | `stress` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, one verification run under the lowered budgets of `tests/Load/config.json.dist` (every check 100%) | 2026-11-22 | 3.69 | not derived; verification run under the lowered budgets | 50 |
| `health` | `spike` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, one verification run under the lowered budgets of `tests/Load/config.json.dist` (every check 100%) | 2026-11-22 | 3.79 | not derived; verification run under the lowered budgets | 50 |
| `subscriptions` | `smoke` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, one verification run under the lowered budgets of `tests/Load/config.json.dist` (every check 100%) | 2026-11-22 | catalog 5.7; delivery 22 | not derived; verification run under the lowered budgets | catalog 50, delivery 50 |
| `subscriptions` | `average` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, one verification run under the lowered budgets of `tests/Load/config.json.dist` (every check 100%) | 2026-11-22 | catalog 5.33; delivery 40 | not derived; verification run under the lowered budgets | catalog 50, delivery 130 |
| `subscriptions` | `stress` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, one verification run under the lowered budgets of `tests/Load/config.json.dist` (every check 100%) | 2026-11-22 | catalog 36.97; delivery 66 | not derived; verification run under the lowered budgets | catalog 240, delivery 310 |
| `subscriptions` | `spike` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, one verification run under the lowered budgets of `tests/Load/config.json.dist` (every check 100%) | 2026-11-22 | catalog 16.35; delivery 52 | not derived; verification run under the lowered budgets | catalog 650, delivery 830 |
| `health` | `smoke` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, verification runs 2 and 3 under the lowered budgets of `tests/Load/config.json.dist`, made consecutively after run 1 above (every check 100%) | 2026-11-22 | 1.92, 0.86 | not derived; verification runs under the lowered budgets | 50 |
| `health` | `average` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, verification runs 2 and 3 under the lowered budgets of `tests/Load/config.json.dist`, made consecutively after run 1 above (every check 100%) | 2026-11-22 | 0.94, 0.82 | not derived; verification runs under the lowered budgets | 50 |
| `health` | `stress` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, verification runs 2 and 3 under the lowered budgets of `tests/Load/config.json.dist`, made consecutively after run 1 above (every check 100%) | 2026-11-22 | 0.86, 0.83 | not derived; verification runs under the lowered budgets | 50 |
| `health` | `spike` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, verification runs 2 and 3 under the lowered budgets of `tests/Load/config.json.dist`, made consecutively after run 1 above (every check 100%) | 2026-11-22 | 3.15, 0.75 | not derived; verification runs under the lowered budgets | 50 |
| `subscriptions` | `smoke` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, verification runs 2 and 3 under the lowered budgets of `tests/Load/config.json.dist`, made consecutively after run 1 above (every check 100%) | 2026-11-22 | catalog 0.77, 0.66; delivery 5, 5 | not derived; verification runs under the lowered budgets | catalog 50, delivery 50 |
| `subscriptions` | `average` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, verification runs 2 and 3 under the lowered budgets of `tests/Load/config.json.dist`, made consecutively after run 1 above (every check 100%) | 2026-11-22 | catalog 1.16, 0.89; delivery 8, 7 | not derived; verification runs under the lowered budgets | catalog 50, delivery 130 |
| `subscriptions` | `stress` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, verification runs 2 and 3 under the lowered budgets of `tests/Load/config.json.dist`, made consecutively after run 1 above (every check 100%) | 2026-11-22 | catalog 93.50, 14.35; delivery 97, 31 | not derived; verification runs under the lowered budgets | catalog 240, delivery 310 |
| `subscriptions` | `spike` | local, 4-core, 8-thread Intel Core i7-1165G7 laptop, Docker 29.10, production image of the branch, `BUILD_IMAGE=0`, `make load-tests`, verification runs 2 and 3 under the lowered budgets of `tests/Load/config.json.dist`, made consecutively after run 1 above (every check 100%) | 2026-11-22 | catalog 9.45, 8.39; delivery 25, 23 | not derived; verification runs under the lowered budgets | catalog 650, delivery 830 |
| `history` | `smoke` | local, 4-vCPU and 15 GB machine that also ran k6, Valkey (3 masters), Kafka and the publisher, everything on one box over loopback, production image built with the proxy CA in its build stages only, app `nofile` 20000 instead of 1048576, a fresh stack per profile with `k6 --out json` (see the measurements of the history scenario), committed script with the confirmed not-found answers and the applied-mutation thresholds (0 dropped iterations, 100% checks, 2037 checks, 1140 requests; run r4) | 2026-12-04 | 10.13 (the highest of the 13 operations, `rest_mark_all_read`; the table of the scenario lists all of them) | not derived; one run | 100 |
| `history` | `average` | local, 4-vCPU and 15 GB machine that also ran k6, Valkey (3 masters), Kafka and the publisher, everything on one box over loopback, production image built with the proxy CA in its build stages only, app `nofile` 20000 instead of 1048576, a fresh stack per profile with `k6 --out json` (see the measurements of the history scenario), committed script with the confirmed not-found answers and the applied-mutation thresholds (0 dropped iterations, 100% checks, 6344 checks, 3431 requests; run r4) | 2026-12-04 | 9.27 (the highest of the 13 operations, `gql_mark_read`; the table of the scenario lists all of them) | not derived; one run | 100 |
| `history` | `stress` | local, 4-vCPU and 15 GB machine that also ran k6, Valkey (3 masters), Kafka and the publisher, everything on one box over loopback, production image built with the proxy CA in its build stages only, app `nofile` 20000 instead of 1048576, a fresh stack per profile with `k6 --out json` (see the measurements of the history scenario), committed script with the confirmed not-found answers and the applied-mutation thresholds (0 dropped iterations, 100% checks, 24913 checks, 13232 requests; run r4) | 2026-12-04 | 25.50 (the highest of the 13 operations, `rest_mark_read`; the table of the scenario lists all of them) | not derived; one run | 250 |
| `history` | `spike` | local, 4-vCPU and 15 GB machine that also ran k6, Valkey (3 masters), Kafka and the publisher, everything on one box over loopback, production image built with the proxy CA in its build stages only, app `nofile` 20000 instead of 1048576, a fresh stack per profile with `k6 --out json` (see the measurements of the history scenario), committed script with the confirmed not-found answers and the applied-mutation thresholds (0 dropped iterations, 100% checks, 14420 checks, 7689 requests; run r4) | 2026-12-04 | 25.90 (the highest of the 13 operations, `gql_delete`; the table of the scenario lists all of them) | not derived; one run | 500 |

### Capacity on one vCPU

On 2026-11-22 the production image was also measured outside the k6 profiles, with the service container limited to one vCPU on the same laptop, against the image of `main` before this change. These are capacity figures, not budgets, and no budget derives from them.

| Measurement | Before | After |
| --- | --- | --- |
| Health requests per second | collapsed at about 350 | 8000 at a p99 of 34 ms |
| Catalog requests per second | not measured | about 16000 |
| Fan-out p99 at 9000 messages per second | 92 ms | 43 ms |
| Fan-out p99 at 18000 messages per second | 203 ms | 86 ms |
| Fan-out p99 at 27000 messages per second | 17554 ms | 165 ms |
| CPU at 18000 messages per second | 42.5% | 32% |
| Resident memory with 3000 SSE subscribers | 148 MiB | 145 MiB |

### Target-platform baseline

The figures above come from one vCPU of a laptop. The service runs on Kubernetes behind the API gateway, so its capacity is measured there: the workflow `capacity.yml` (Actions, "Capacity", "Run workflow"; it never runs on a pull request) builds the production image, creates a kind cluster, installs Strimzi, the Helm chart and a publisher, and runs `scripts/ci/capacity.sh`. The same script runs against any disposable cluster that is the current `kubectl` context and holds the image `notification-service:capacity`; a cluster of the node size of the target platform gives the baseline of that platform, while the hosted runner (four vCPU shared with K6, Kafka and the kubelet) gives a baseline to compare later runs with.

The workflow and its inputs are on the branch (the chart and Strimzi manifests of issue #27, the K6 Job of issue #28). The first complete run, the baseline of the hosted runner, is recorded below; the baseline of a node of the target size is still to be made.

What one run does, in order, with a pod of up to 2 CPU and 2 GiB (`tests/Load/k8s/capacity/values.yaml`; the limits are above the production reference so that the run shows where the pod saturates and not where a limit cuts it):

1. The K6 scenarios `health` and `subscriptions` with the profiles `average`, `stress` and `spike`, each as a Kubernetes Job, while the script samples the CPU, the working set and the subscribers of the pod every five seconds (the stats summary of the kubelet and the status route, no metrics server).
2. The `subscriptions` average profile at each publisher rate of `ceiling_rates` (10, 100, 500 and 1 000 events per second) and then, while the last rate stays within the budget, at double the rate up to `ceiling_max_rate` (default 4 000, so that the run stays within the 45 minutes the repository allows a job; raise it on a cluster with a longer budget or run the script by hand). The script reads the delivery p99 of every run from its K6 log and compares it with 100 ms (`CAPACITY_DELIVERY_BUDGET_MS`); the pass or fail of the K6 run is not used, because the `subscriptions` average profile has a looser delivery threshold of 130 ms. The highest rate within 100 ms is the event-rate ceiling of one pod.
3. A rolling restart of two replicas under continuous load: the `subscriptions` average profile runs back to back (one run after the other, no pause) until the rollout is over, and the restart starts once the K6 subscribers are connected, with a client that resumes through `Last-Event-ID`. The run fails when the K6 runs did not cover at least 90% of the seconds of the rollout (the timestamps of `phases.tsv` against the restart command and the last old pod gone), when an old pod does not exit with status 0, when fewer than two old pods were seen, when the client did not reconnect, or when the events it received (one `seq` that grows by one for each event) have a gap.

The artifact `capacity-results` (90 days) holds the K6 logs, `samples.tsv`, `phases.tsv`, `delivery-p99.tsv`, the restart evidence and `summary.md`, which the job also writes to its summary. Crossed K6 thresholds are results, not failures of the job.

The fixed profiles do not saturate a pod. At their peaks `stress` holds about 1 500 and `spike` about 2 250 subscribers, while the laptop run above held 3 000 on one vCPU, and the publisher is a shell producer with a ceiling of its own. `summary.md` therefore states `S_max` and the event-rate ceiling as a lower bound ("at least", marked LOWER BOUND) whenever no profile and no rate crossed 100 ms. A lower bound is not entered as `S_max` in the table below and no `MAX_SUBSCRIBERS` derives from it: the figure stays `pending` until a run holds a profile that crosses the budget (a `saturation` profile with more subscribers in `tests/Load/config.json.dist`, added with the K6 Job of issue #28 or after it) or a rate that does. The Strimzi operator chart is installed by digest, like the other third-party artifacts of the run.

Results of the first complete run, GitHub Actions run 46545451364 of 2026-12-01 (artifact `capacity-results`, figures from its `summary.md`, `samples.tsv`, `phases.tsv` and `delivery-p99.tsv`). Two earlier runs are not the baseline: in run 46523227609 the rolling restart did not complete because the pod request was one CPU and the surge pod did not fit on the node (the request is now 250m CPU and 512Mi in `values.yaml`), and in run 46534561360 the check `restart-exit-status` failed although both old pods had exited with status 0 (a parser bug of the pod watch in `scripts/ci/capacity.sh`, fixed on this branch).

| Measurement | Value | Run |
| --- | --- | --- |
| Platform (cluster, node size, Kubernetes version) | kind v0.33.0 with one node of Kubernetes 1.34.11 on a hosted `ubuntu-24.04` runner of 4 vCPU and 15.6 GiB, shared with Kafka, the Strimzi operators, the shell publisher and K6; pod of up to 2 CPU and 2 GiB, request 250m and 512Mi | 46545451364 |
| Subscribers per pod at a delivery p99 of 100 ms (`S_max`) | not final: at least 2 000 (LOWER BOUND). No fixed profile crossed the budget, but the figures are whole-run K6 p99s, ramp up and down included, not p99s at the peak: 14 ms for `average` (peak 400 subscribers), 59 ms for `stress` (peak 2 000) and 49 ms for `spike` (peak 1 608). A p99 at the plateau was not measured, so even "at least 2 000" is indicative, not established | 46545451364 |
| Idle working set of a pod with a filled window | about 108 MiB: the lowest sample after the `stress` profile with no subscribers and events flowing (107.8 MiB). The window (`EVENT_WINDOW_START_EVENTS` 20 000) may not have been full, so it is not a ceiling | 46545451364 |
| Memory per connection (`m`) | estimate only, about 50 KiB: (106 MiB at 2 000 subscribers, `stress`, less 24.7 MiB at 400, `average`) / 1 600. It is not usable for sizing: the kubelet statistics lag the status route by one or two samples, and the window filled during the same phases | 46545451364 |
| CPU at `S_max` and at 100 events per second | 0.39 cores at the 2 000 subscribers of `stress` (the 0.39 of `spike` at 1 608 is the same sample window); 0.12 cores in the 100 events per second run. Neither is a CPU at `S_max`, which is not found | 46545451364 |
| Event-rate ceiling of one pod (highest `ceiling-N` rate within 100 ms; a lower bound when no rate crossed it) | not determined on this platform. Run 3: 10 events per second passed (p99 14 ms), 100 crossed (124 ms), 500 crossed (904 ms), 1 000 failed. Run 2 (46534561360): 10, 100 and 500 passed (16, 45 and 86 ms), 1 000 failed with request timeouts. Run 1 (46523227609): 100 failed (1.22 s), 500 passed, 1 000 failed. Run 4 (46562459368): 10 and 100 passed (15 and 34 ms), 500 crossed (122 ms), 1 000 failed | 46545451364, 46534561360, 46523227609, 46562459368 |
| Rolling restart: old pods that exited with status 0 | 2 of 2; the K6 runs covered 24 of the 24 seconds of the rollout (the same in run 3, 46545451364) | 46562459368 |
| Rolling restart: events lost by the resuming client | 0: 8 938 events (`seq` 76 to 9 013) over 2 connections, with no gap in `seq` and published from before the rollout began until after it ended (the edge check of the publish times), so every event published during the rollout was received. Run 3 (46545451364) also had no gap (8 871 events), but predates the edge check | 46562459368 |

What the results do and do not say:

- `S_max` stays `pending` as a final figure. By the rule above, a lower bound is not entered as `S_max`, so `MAX_SUBSCRIBERS`, the memory request and limit, the CPU request and limit and the autoscaler settings below cannot be derived yet, and no number for them is given here.
- The CPU of the service pod stayed between 0.1 and 0.3 cores during the event-rate runs, far below the limit of 2 CPU. The limiting component is unconfirmed: the ceiling moved between 10 and 500 events per second from run to run, and the single node of four vCPU shared with Kafka, Strimzi, the publisher and K6 is the likely but unproven cause; a service-side limit such as blocking or limited concurrency is not ruled out. The event-rate ceiling is therefore not stable on the hosted runner. The trigger of ADR 0029 cannot use it until a run on a node of the target size exists.
- The restart result of run 4 (46562459368, with the edge check: no old pod with a non-zero status, no event lost, the rollout covered by load) holds on this platform and does not depend on `S_max`.
- The open work is a run on a node of the target size and a `saturation` profile with more subscribers, so that a profile crosses 100 ms.

How the sizing follows from the results (the numbers go to the deploy repository and to the chart values):

- `MAX_SUBSCRIBERS` is 80% of `S_max`, rounded down to a multiple of 500: the rest is the headroom of a spike, because streams are sticky and a new pod takes none of the old ones.
- The memory request and limit are equal, `idle working set + MAX_SUBSCRIBERS x m x 1.3`: memory cannot be taken back, and an out-of-memory kill drops every subscriber of the pod at once. Check that `EVENT_WINDOW_MAX_BYTES` is part of the idle working set.
- The CPU request is the CPU seen at half of `MAX_SUBSCRIBERS` at the design event rate; the CPU limit is the peak CPU at `MAX_SUBSCRIBERS` times 1.5, so a burst of fan-out is not throttled.
- The autoscaler (`autoscaling.*` of the chart) scales on CPU with a target at which a pod holds about 70% of `MAX_SUBSCRIBERS`; `minReplicas` is at least 2 (the disruption budget and the rolling restart), `maxReplicas` is the expected peak of subscribers divided by `MAX_SUBSCRIBERS`, rounded up, plus one, and scale-down stays slow (the chart's 10 minutes), because every pod removed drops its subscribers.
- The event-rate ceiling feeds the trigger of [ADR 0029](adr/0029-multi-partition-design-and-trigger.md): work on more than one partition starts when the sustained rate of the topic is above half of it.
- The termination budget does not change with the measurements: preStop, grace period, keep-alive and a margin ([operations.md](operations.md#termination-timeout-and-prestop-delay)).

## Running the tests

| Target | What it does |
| --- | --- |
| `make smoke-load-tests` | every scenario, smoke profile |
| `make average-load-tests` | every scenario, average profile |
| `make stress-load-tests` | every scenario, stress profile |
| `make spike-load-tests` | every scenario, spike profile |
| `make load-tests` | every scenario, all four profiles |
| `make execute-load-tests-script scenario=health runAverage=false runStress=false runSpike=false` | one scenario; every profile runs unless its switch (`runSmoke`, `runAverage`, `runStress`, `runSpike`) is set to `false`, so this example runs the smoke profile only; the selected profiles run one after the other with the pause `delayBetweenScenarios` between them, also when a profile in the middle is switched off |
| `make lint-load-tests` | ESLint and Prettier on the load-test JavaScript |

Every run writes one self-contained HTML dashboard to `tests/Load/results/<prefix><scenario>.html` and prints K6's end-of-run summary with the statistics `avg,min,med,max,p(95),p(99)`. The prefixes are `smoke-`, `average-`, `stress-`, `spike-` and `all-`; a run of `make execute-load-tests-script` has none. The directory is git-ignored apart from its `.gitignore`. CI uploads it as the artifact `load-test-results` (14 days).

The scenario script `execute-load-test.sh` in `tests/Load` is the single entry point of every runner. It exits with status 2 and prints its usage when the scenario is empty or unknown.

## Adding a scenario

A scenario is one script and one configuration entry; no runner needs an edit.

1. Create `tests/Load/scripts/<scenario>.js`. Copy `tests/Load/scripts/health.js` and change the request and the checks. The script builds its options from the configuration through the helpers in `tests/Load/utils`.
2. Add `endpoints.<scenario>` to `tests/Load/config.json.dist` with the four profiles (`smoke`, `average`, `stress`, `spike`), each with `threshold`, `rps`, `vus` and `duration`, in the shapes of the table above. A field that only your script reads, such as `deliveryThreshold` and `hold` of the `subscriptions` scenario, goes into the same profile objects.
3. Start with ceilings you can defend, then derive the budgets with the budget rule once a measurement exists.
4. Run `make execute-load-tests-script scenario=<scenario> runAverage=false runStress=false runSpike=false` (the smoke profile only), then `make smoke-load-tests`, which now includes the scenario.
5. Run `make lint-load-tests`. The JavaScript runs in K6, not in Node: only the K6 globals (`__ENV`, `__VU`, `__ITER`, `open`) exist, and `console` is forbidden.
6. Add the measurement to the table above.

Only the four budget values of the shipped configuration are protected in `config.json.dist`, and `utils/thresholdsBuilder.js` is protected as a file: run `make validate-configuration` when you change either.

The assistant skill `load-testing` lists the same steps, with the `health` scenario as its illustration.

## The isolated environment

Schemathesis and K6 run against the production image in a compose project of their own, `<project>-load`, never against the development stack. The project has its own network and volumes, publishes no broker port, and publishes the service on `LOAD_TEST_APP_PORT` (default `18081`). It also runs `load-test-publisher`, which writes the events of the `subscriptions` scenario to its broker from the start of the project to its removal; the service of the project keeps the type of those events in its notification history (`HISTORY_EVENT_TYPES`), and it starts three Valkey nodes (a cluster of three masters) that the service waits for, so the `history` scenario reads the same events. The development service on port 8081 is a debug build and keeps running next to it.

`scripts/with-load-test-stack.sh` builds the production image (unless `BUILD_IMAGE=0`), starts the project and waits until it is healthy, runs the given command with `API_HOST=localhost` and `API_PORT=$LOAD_TEST_APP_PORT`, and always removes the project with its volumes, also when the command fails. When the command fails (a crossed K6 threshold, a failed Schemathesis check), it prints a line with the exit status and the logs of the project, the service's included, to standard error before it removes the project, and exits with the status of the command. It exits with status 2 and prints the logs when the environment does not become healthy.

To test a service that already runs elsewhere, call the runners directly with `API_HOST` and `API_PORT` set; no environment is started then.

## The Kubernetes Job

`make k8s-load-tests` runs one scenario as a Kubernetes Job against the service that is deployed in a cluster, waits for the Job and prints the K6 summary. Use it to measure on the hardware of the cluster, from inside it, so the numbers do not include the network between a laptop and the cluster. Nothing outside Kubernetes is needed: the host needs `kubectl`, a context that points at the cluster (`KUBECONFIG` and the current context decide) and, in the namespace, the rights the runner uses: `create`, `get` and `delete` on `jobs` and `configmaps`, `get` and `list` on `pods` (the log and the pod list of a timed-out run) and `get` on `pods/log`.

```sh
make k8s-load-tests                                   # scenario health, profile smoke, service notification-service:8081
make k8s-load-tests scenario=health profile=stress namespace=notifications
make k8s-load-tests namespace=perf remote_write_url=http://prometheus.monitoring:9090/api/v1/write
```

Parameters (all optional):

| Parameter | Default | Meaning |
| --- | --- | --- |
| `scenario` | `health` | a script of `tests/Load/scripts`, without `.js`; a profile name that is no scenario (`scenario=smoke`) means that profile of `health` |
| `profile` | `smoke` | `smoke`, `average`, `stress`, `spike` or `all`; one Job runs the profiles named |
| `namespace` | the namespace of the current context | where the Job and its ConfigMaps are created |
| `api_host` | `notification-service` | the name of the Service of the deployment, as the pod resolves it |
| `api_port` | `8081` | the port of that Service |
| `remote_write_url` | none | a Prometheus remote-write endpoint; the Job then exports its metrics with the K6 output `experimental-prometheus-rw`. The URL is stored as plain text in the Job and K6 prints it, so it must not carry credentials (`user:password@` is refused) |
| `job_timeout` | `900` | seconds to wait for the Job; the Job's own deadline is 60 seconds longer |
| `keep_job` | `false` | `true` keeps the Job and the ConfigMaps for inspection |

The Job template is `tests/Load/k8s/k6-job.yaml` and the runner is `tests/Load/k8s/run-k8s-load-test.sh`. The runner:

1. Creates (`kubectl create`, which fails when a name exists and never overwrites) three ConfigMaps from `tests/Load`, named after the Job (`k6-load-test-<UTC time>-<6 hex characters>`) so that runs that overlap in one namespace never share or delete each other's files: `<job>-scripts` (the scenarios), `<job>-utils` (the helpers) and `<job>-config` (`config.json.dist`, the profile settings and budgets). The Job mounts them at `/loadTests/scripts`, `/loadTests/utils` and `/loadTests/config.json.dist`, so a new scenario needs no change of the template and no image is built.
2. Renders the template and creates the Job, named like the ConfigMaps, `k6-load-test-<UTC time>-<6 hex characters>`. The Job runs the pinned stock K6 image of `make/tool-versions.mk` with `API_HOST` and `API_PORT` set, as a non-root user with a read-only root file system, no capabilities, no service account token and no retries (`backoffLimit: 0`).
3. Polls the Job every `POLL_SECONDS` (default 5) until it succeeds or fails, or until `job_timeout` ends. A failed poll (an API-server blip) is retried; after 12 failed polls in a row the runner stops waiting, still collects the log and fails. K6 ends with a failure when a threshold is crossed or the success rate of the checks is not above 99%, so the Job fails then.
4. Prints the log of the pod, which ends with the K6 summary, and keeps a copy in `tests/Load/results/k8s/<job>.log` (the directory is `K8S_LOAD_RESULTS_DIR` when it is set).
5. Deletes the Job and the ConfigMaps that it created (never one that already existed), unless `keep_job=true`. The Job also carries `ttlSecondsAfterFinished: 3600`, which removes it when the runner was killed.

The exit status is 0 when the Job succeeded and non-zero when K6 failed or the Job timed out; Make reports it as status 2.

Things to know before a run:

- The service accepts connections only from the API gateway. Run the Job in a namespace whose network policy admits it, or add the label `app.kubernetes.io/name: k6-load-test` of the Job's pod to the policy of the service. A refused connection shows as failed checks in the summary.
- The `health` scenario needs nothing else. The `subscriptions` scenario holds subscribers of the event type `load.test` and measures the delay of events that carry their send time in `data.sentAtMs`; the cluster needs a publisher that writes such events to the topic (the compose stack runs `load-test-publisher` for this, see `docker-compose.load_test.override.yml`). Without one the scenario stops in its `setup`.
- The budgets of `config.json.dist` are those of the local runs. A run on a cluster that crosses them is a measurement, not a fault: record it in the table `Measured values` and derive a budget with the rule above instead of loosening one to make a run pass.
- The Job's pod is limited to 2 CPUs and 1 GiB. A `stress` or `spike` profile of the `subscriptions` scenario needs more; raise the limits in `tests/Load/k8s/k6-job.yaml` for such a run rather than measuring the load generator.
- `make smoke-load-tests` and the other local targets stay the way to run the scenarios against the isolated compose environment; the Job is not part of any pipeline.

### What is verified

The Bats suite (`make_k8s_load_tests.bats`) runs the target with a stand-in for `kubectl`: it asserts the objects that are created, the rendered Job (scenario, profile, service, the optional remote-write output), the outcome for a succeeded, a failed and a timed-out Job, the cleanup, the per-Job ConfigMap names, the retry of a failed poll and the refusal of bad input (a remote-write URL with credentials included). Nothing in CI starts a cluster; the first run against a real cluster is yours, and a kind cluster with the production image loaded is enough for `scenario=health profile=smoke`.
