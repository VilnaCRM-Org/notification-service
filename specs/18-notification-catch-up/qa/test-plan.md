# Test plan: notification catch-up (issue #18)

The approach is in [test-strategy.md](test-strategy.md); the cases are in [test-cases.md](test-cases.md); the results are in [qa-report.md](qa-report.md).

## Item under test

- Branch `feat/18-notification-catch-up`, worktree `/home/user/ns-wt/f17b`. Round 1 ran at commit `082682e`; rounds 2 to 7 ran at `3b3d65f`, `58b73c9`, `a4d2ac0`, `fb423ea`, `47aa064` (round 6) and `87b52b4` (round 7), and the behaviour of the reconnect rules (review 6, QA-R5-1) is covered by the automated cases listed in [test-cases.md](test-cases.md) from TC-SSE-14, TC-SSE-15, TC-WS-09 and TC-GQS-07 and by the live results of rounds 5 to 7 (round 6 checks the replay that ignores the floor, round 7 the documented limit and the `connectCatchUp` recipe).
- Old version for the rolling deploy: the #17 release `8bdadf6` (merge base of the branch), built into a separate target directory.

## Environment

| Component | Where | Notes |
| --- | --- | --- |
| Kafka (plaintext) | `f17-kafka-1`, `localhost:9095` | topic `notifications`, one partition; records produced with `kafka-console-producer.sh` inside the container |
| Kafka (SASL_SSL) | `f17-kafka-tls-1`, `localhost:9097` | integration tests only |
| Valkey Cluster | `f17-valkey-host-{1,2,3}-1`, `localhost:7001-7003` | three masters; slots 0-5460, 5461-10922, 10923-16383 |
| Node A | `target/debug/service serve`, port 8191 | group `qa18-g`, `CORS_ALLOWED_ORIGINS=https://app.example.com`, `LOG_LEVEL=debug` |
| Node B | same binary, port 8192 | group `qa18-g` |
| Node C | same binary, port 8194 | `VALKEY_URLS=` (history disabled) |
| #17 pod | binary of `8bdadf6`, port 8193 | group `qa18-g` |
| Settings of all nodes | | `EVENT_TYPES=crm.broadcast,load.test,notification.unread-count,order.paid,user.created,task.assigned`, `HISTORY_EVENT_TYPES=order.paid:orderId+amount,user.created,task.assigned:taskId`, other values from `.env` (`HISTORY_CAP` 100, `HISTORY_TTL` 24h, `CATCH_UP_STORE_WAIT` 3s, `HISTORY_PROGRESS_REFRESH` 1s, `VALKEY_COMMAND_TIMEOUT` 1s) |

The f17 stack is shared and stays up; no second compose project is started. Scripts and raw evidence: the local QA run logs (`h.py` helpers, `ws.mjs` WebSocket client, `svc.sh`/`svc_old.sh` node launchers, `t_*.py` case scripts, `results-final.tsv` per-check results, `*.log` suite and node logs).

## Schedule (as executed)

1. Automated suites through make, in order: `unit-tests`, `integration-tests`, `e2e-tests` (with `-o ensure-deps`, against the running f17 stack).
2. Build the service and the #17 binary.
3. Manual blocks, in order: REST `after`/`since`/view and parity (`t_rest.py`); state digest and CORS (`t_state.py`, curl); SSE (`t_sse.py`); WebSocket (`t_ws.py`, `t_ws2.py`, `t_ws3.py`); GraphQL subscription (curl); behind (`t_behind.py`); store down (`t_down.py`); consumer lag across nodes (`t_lag.py`); Kafka down (`t_kafka.py`); cap and retention gap (`t_cap.py`); rolling deploy (`t_roll1.py`, `t_roll2.py`); `check-config`; Helm; metrics; log privacy (re-run of the REST, SSE and state blocks on a fresh log); history disabled; frozen master; exploratory (`t_exp.py`); security spot checks.
4. Gates spot check: `docs-check`, `validate-contract-snapshots`, `openapi-diff`, `graphql-diff`, `architecture`, `validate-helm-chart`.
5. Report.

## Responsibilities

QA engineer (this pass): plan, execution, report. Fixes and commits: the implementing session. The QA documents are committed with the branch.

## Risks to the plan and mitigations

| Risk | Mitigation |
| --- | --- |
| Other sessions' traffic on the shared topic | fresh random owner ids per case; assertions compare per-owner sets |
| A WebSocket command races a fast single-page replay | the race is made deterministic by holding the stream in its store wait with consumer lag (TC-WS-07); the unit test of the pump covers the mid-batch case |
| Fault injection leaves the stack broken | every pause is undone in a `finally`; the stack was checked healthy and unpaused at the end |
| No `helm` binary on the host | the pinned `helm-unittest` image of `scripts/validate-helm-chart.sh` is used for `helm template` |
| `kubeconform` cannot download CRD schemas through the proxy (TLS) | recorded as environmental; lint and unit tests of the chart still run |

## Deliverables

`test-strategy.md`, `test-plan.md`, `test-cases.md`, `qa-report.md` in `specs/18-notification-catch-up/qa/`.
