# Agent Guide

This file tells AI coding assistants how to work in this repository: a Rust service template with one crate per bounded-context layer, built to be copied and extended. It is guidance only; it adds no behaviour and the gates enforce what it says.

## Mandatory Workflow For AI Agents

1. Read [`.claude/skills/AI-AGENT-GUIDE.md`](.claude/skills/AI-AGENT-GUIDE.md).
2. Read [`.claude/skills/SKILL-DECISION-GUIDE.md`](.claude/skills/SKILL-DECISION-GUIDE.md) and choose the skill that matches the task.
3. Read the `SKILL.md` of that skill and follow it before you claim the work is complete.

## Working Rules

- Run every tool through `make`. Do not call cargo, docker or the linters directly unless a skill says so; `make help` lists the targets.
- Never change an item listed in `protected-config.toml` to obtain a pass. A maintainer approves such a change: the session is restarted with `ALLOW_PROTECTED_CONFIG_EDIT=1` and the pull request carries the label `approved-config-change`.
- The tests that need services run through `make`, which starts the Kafka brokers and the three-master Valkey Cluster of the notification history (`make ensure-deps`). Use the cluster client in code and tests, key every history key `nh:{<owner>}:<suffix>`, keep every script on the keys of one owner and never scan or flush the cluster; a test uses an owner of its own.
- Keep Domain crates free of frameworks and I/O. `make architecture` fails when a layer or a bounded context reaches across a boundary.
- Regenerate the contract snapshots and update `workspace.dsl` in the same change that alters a contract or adds, removes or relates a crate.
- Follow the commit and pull-request title form `type(#issue): subject` described in `CONTRIBUTING.md`.
- Install the git hooks with `make install-hooks` and never bypass them (`--no-verify`); releases and `CHANGELOG.md` are produced by the release job from the commit history, never by hand.
- Do not write `#[allow]`. A lint suppression is an `#[expect]` with a reason, and only where the lint policy permits it. The same holds for an inline directive of shellcheck, hadolint, yamllint, markdownlint, ESLint or zizmor: it names exactly one rule and carries a reason, after it where the linter allows one or on the comment line above (G31 rule (g), `make validate-invariants`).

## Verification

Run the targets below, in this order, before you declare a change complete. The list is the output of `make ci-list`, the gate targets that `make ci` runs, and `make docs-check` fails when the two differ. Other documents link to this section and do not repeat it.

<!-- verification:start -->

```bash
make validate-configuration
make validate-invariants
make secrets-scan
make lint-repo
make lint-load-tests
make validate-architecture-model
make format-check
make validate-manifest
make check-crate-isolation
make static-analysis
make complexity
make architecture
make check-security
make unused-dependencies
make check-requirements
make check-event-types
make docs-check
make tests-with-coverage
make doc-tests
make e2e-tests
make validate-contract-snapshots
make validate-openapi-spec
make openapi-diff
make graphql-diff
make mutation-tests-diff
make build-prod-image
make image-scan
make schemathesis-validate
make smoke-load-tests
make bats
```

<!-- verification:end -->

For a change that touches only documentation, run `make lint-repo docs-check`. A change below `deploy/` also runs `make validate-helm-chart`; it is no gate of `make ci`, because a gate needs an allow rule in a protected file, and it needs Docker and network access.

`make e2e-tests` in the list is the in-process suite. `make e2e-org` is the org-wide suite against the real gateway, IAM, Kafka and Valkey Cluster; it is no gate, needs Docker and takes minutes. A change under `tests/e2e/org/`, `scripts/e2e-org*.sh` or `.github/workflows/org-e2e.yml` also runs `make e2e-org-check` (no Docker daemon needed); see [`docs/org-e2e.md`](docs/org-e2e.md).

## Close-Out

When you finish, state which targets you ran and their result, which targets you did not run and why, and every deviation from a skill or from these rules.

## Skills

The skills are listed in [`.claude/skills/README.md`](.claude/skills/README.md), the only skill inventory.

<!-- rust-backend-sdlc:begin -->

## rust-backend-sdlc governance (managed block — do not edit between markers)

The rust-backend-sdlc plugin writes this block and restores it when its setup command runs again. The values it refers to live in the project profile `.claude/rust-sdlc.yml`, which is committed together with this block.

- Skill triage: before implementation or review work, every plugin skill receives a recorded verdict, EXECUTE with evidence or NOT APPLICABLE with a reason. The rule is: every skill verdict recorded, no silent skips. A full skill body is loaded only on EXECUTE.
- Repository rules first: `AGENTS.md` and the skills listed in `.claude/skills/README.md` win over a plugin skill of the same name; the plugin skill adds only its loop, its evidence format and its escalation block.
- Tighten-only quality bars: the `quality.*` keys of the profile may only equal or tighten the values of the gates, and a file listed in `protected-config.toml` is never changed to make a check pass.
- Execution through make: every tool runs through the target that the `make.*` keys of the profile map; the order of the checks is the verification section of `AGENTS.md`.
- Commits and pull-request titles use the form type(#issue): subject, and the git hooks are never bypassed.
- Protected configuration is escalated to a maintainer with the approval label, never edited by an agent.
- Plugin commands, named here in prose: /rs-sdlc drives a feature from issue to finished pull request; /rs-sdlc-setup restores this block; /rs-sdlc-new-service, /rs-sdlc-new-context, /rs-sdlc-issue, /rs-sdlc-plan, /rs-sdlc-implement, /rs-sdlc-review, /rs-sdlc-qa and /rs-sdlc-finish-pr run one step each.

<!-- rust-backend-sdlc:end -->
