#!/usr/bin/env python3
"""Check deploy/routes and deploy/platform against the files of this repository that they must agree with.

Run by scripts/validate-service-chart.sh; needs PyYAML. Exit status: 0 no finding, 1 a finding.

- The routes are those of tests/e2e/org/routes/notification-service.json, which the org suite runs against the real
  gateway, and every public path of the OpenAPI document has its route.
- Two keep-alives of a stream fit into the idle timeout that its route sets.
- No route is anonymous and none sends credentials of a browser.
- The user of the Kafka declaration has exactly the operations that the service needs, on literal names.
- The event types of the chart are those of event-types.yaml, without the type of the load test.
"""

import json
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
# Served to the platform, or a page for developers; never to a client of the gateway.
INTERNAL = {"/ping", "/metrics", "/api/health", "/api/docs", "/api/docs/openapi.json", "/api/docs/{file}"}
LOAD_TEST_TYPE = "load.test"
ACCESS = {
    ("topic", "notifications"): {"Read", "Write", "Describe"},
    ("topic", "iam.events.v1"): {"Read", "Describe"},
    ("group", "notification-history"): {"Read"},
}
# Another key could widen a grant, for example to every name with a prefix.
ACL_KEYS = {"user", "resource", "name", "operations"}
GRANT_KEYS = {"consumer", "topic", "operations", "group"}


def load(path):
    text = (ROOT / path).read_text(encoding="utf-8")
    return json.loads(text) if path.endswith(".json") else yaml.safe_load(text)


def by_operation(document):
    return {(method, route["pathPattern"]): route for route in document["routes"] for method in route["methods"]}


def comparable(route):
    """The settings that the suite has proven; `enforcement` is explicit in the deployed file only."""
    return {key: value for key, value in route.items() if key != "enforcement"}


def check_routes(config):
    deployed = by_operation(load("deploy/routes/notification-service.json"))
    tested = by_operation(load("tests/e2e/org/routes/notification-service.json"))
    for operation in sorted(deployed.keys() ^ tested.keys()):
        yield f"route {operation}: only in one of deploy/routes and tests/e2e/org/routes"
    keep_alive = int(re.fullmatch(r"([0-9]+)s", config["STREAM_KEEP_ALIVE"]).group(1)) * 1000
    for operation, route in deployed.items():
        if operation in tested and comparable(route) != comparable(tested[operation]):
            yield f"route {operation}: differs from the route that the org suite runs"
        if route.get("anonymous") or route.get("enforcement") != "enforce":
            yield f"route {operation}: the gateway must enforce the rights of the caller"
        if route["cors"]["allowCredentials"]:
            yield f"route {operation}: CORS must not allow credentials"
        if route.get("streaming") and route.get("idleTimeoutMs", 0) <= 2 * keep_alive:
            yield f"route {operation}: two keep-alives of {keep_alive} ms do not fit into its idle timeout"
    for path, item in load(".github/openapi-spec/spec.yaml")["paths"].items():
        for method in item:
            if path not in INTERNAL and (method.upper(), path) not in deployed:
                yield f"route ({method.upper()}, {path}): in the OpenAPI document, not in deploy/routes"


def check_kafka(config):
    kafka = load("deploy/platform/kafka.yaml")["kafka"]
    if [user["name"] for user in kafka["users"]] != [config["KAFKA_SASL_USERNAME"]]:
        yield "kafka.yaml: the one user must be KAFKA_SASL_USERNAME of the chart"
    access = {}
    for acl in kafka["acls"]:
        if acl.keys() != ACL_KEYS:
            yield f"kafka.yaml: an ACL has the keys {sorted(acl)}, only {sorted(ACL_KEYS)} are allowed"
        if acl["user"] != config["KAFKA_SASL_USERNAME"]:
            yield f"kafka.yaml: an ACL names the user {acl['user']}"
        access.setdefault((acl["resource"], acl["name"]), set()).update(acl["operations"])
    if access != ACCESS:
        yield f"kafka.yaml: the ACLs grant {access}, the service needs {ACCESS}"
    wanted = {("topic", config["KAFKA_TOPIC"]), ("topic", config["IAM_EVENTS_TOPIC"]), ("group", config["HISTORY_CONSUMER_GROUP"])}
    if access.keys() != wanted:
        yield "kafka.yaml: the names differ from KAFKA_TOPIC, IAM_EVENTS_TOPIC and HISTORY_CONSUMER_GROUP of the chart"
    if [(topic["name"], topic["partitions"]) for topic in kafka["topics"]] != [(config["KAFKA_TOPIC"], 1)]:
        yield "kafka.yaml: the service has one topic with one partition (ADR 0015)"
    grants = load("deploy/platform/kafka-grants.yaml")["grants"]
    if any(grant.keys() != GRANT_KEYS for grant in grants):
        yield f"kafka-grants.yaml: a grant has other keys than {sorted(GRANT_KEYS)}"
    consumed = {(grant["topic"], frozenset(grant["operations"]), grant["group"]) for grant in grants}
    if consumed != {(config["IAM_EVENTS_TOPIC"], frozenset(ACCESS["topic", "iam.events.v1"]), config["HISTORY_CONSUMER_GROUP"])}:
        yield "kafka-grants.yaml: the grant differs from the ACL on the IAM topic"


def check_event_types(config):
    types = {entry["name"]: entry for entry in load("event-types.yaml")["types"] if entry["name"] != LOAD_TEST_TYPE}
    if config["EVENT_TYPES"] != ",".join(sorted(types)):
        yield f"values.yaml: EVENT_TYPES is not the registry: {','.join(sorted(types))}"
    stored = [
        name + (":" + "+".join(entry["history"]["parameters"]) if entry["history"].get("parameters") else "")
        for name, entry in sorted(types.items())
        if "history" in entry
    ]
    if config["HISTORY_EVENT_TYPES"] != ",".join(stored):
        yield f"values.yaml: HISTORY_EVENT_TYPES is not the registry: {','.join(stored)}"


def main():
    config = load("deploy/chart/values.yaml")["vilna-service"]["config"]
    findings = [*check_routes(config), *check_kafka(config), *check_event_types(config)]
    for finding in findings:
        print(f"check-platform-requests: {finding}", file=sys.stderr)
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
