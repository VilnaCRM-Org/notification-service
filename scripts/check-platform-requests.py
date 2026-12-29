#!/usr/bin/env python3
"""Check deploy/routes and deploy/platform against the files of this repository that they must agree with.

Run by scripts/validate-service-chart.sh; needs PyYAML. Exit status: 0 no finding, 1 a finding.

- The routes are those of tests/e2e/org/routes/notification-service.json, which the org suite runs against the real
  gateway, and every public path of the OpenAPI document has its route.
- Two keep-alives of a stream fit into the idle timeout that its route sets.
- No route is anonymous and none sends credentials of a browser.
- The Kafka declaration has one topic of the service, and its user has exactly the operations that it needs, on literal
  names; it writes to its own topic only.
- The declaration has no other key, and the rates of the user stay below the limits here. The settings of the topic are
  left to the review.
- The chart holds the same declaration, switched off, and the values of an environment only switch it on and add the
  sealed passwords: no environment may widen a right.
- The alerts and the routes that the chart carries are those of deploy/observability, whose rule tests run in CI, and of
  deploy/routes.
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
# The variable of the chart that holds the name, the kind of the name, and what the service may do with it.
ACCESS = {
    "UNREAD_COUNT_TOPIC": ("topic", {"Read", "Write", "Describe"}),
    "KAFKA_TOPIC": ("topic", {"Read", "Describe"}),
    "IAM_EVENTS_TOPIC": ("topic", {"Read", "Describe"}),
    "HISTORY_CONSUMER_GROUP": ("group", {"Read"}),
}
ACL_KEYS = {"user", "type", "name", "pattern", "operations"}
# The platform gives the topics with this prefix to the service (grants.yaml of its Kafka add-on).
OWN_PREFIX = "notification."
KAFKA_KEYS = {"enabled", "topics", "users", "acls"}
# The most bytes per second for each broker.
RATES = {"producerByteRate": 1048576, "consumerByteRate": 10485760}
# A chart can read files of its own directory only.
COPIES = {
    "deploy/observability/prometheusrule.yaml": "deploy/chart/files/prometheusrule.yaml",
    "deploy/routes/notification-service.json": "deploy/chart/files/routes.json",
}
# All that the values of one environment may say about Kafka.
ENVIRONMENT_KEYS = {"enabled", "sealedUsers"}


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


def check_chart_kafka():
    requested = {**load("deploy/platform/kafka.yaml")["vilna-service"]["kafka"], "enabled": False}
    if load("deploy/chart/values.yaml")["vilna-service"].get("kafka") != requested:
        yield "values.yaml: vilna-service.kafka is not deploy/platform/kafka.yaml, switched off"
    for path in sorted((ROOT / "deploy/chart").glob("values-*.yaml")):
        kafka = ((load(f"deploy/chart/{path.name}") or {}).get("vilna-service") or {}).get("kafka") or {}
        for key in sorted(kafka.keys() - ENVIRONMENT_KEYS):
            yield f"{path.name}: vilna-service.kafka.{key} belongs into values.yaml, for every environment alike"


def check_copies():
    for source, copy in COPIES.items():
        if (ROOT / source).read_bytes() != (ROOT / copy).read_bytes():
            yield f"{copy}: is no copy of {source}"


def check_kafka(config):
    kafka = load("deploy/platform/kafka.yaml")["vilna-service"]["kafka"]
    if [user["name"] for user in kafka["users"]] != [config["KAFKA_SASL_USERNAME"]]:
        yield "kafka.yaml: the one user must be KAFKA_SASL_USERNAME of the chart"
    if kafka.keys() != KAFKA_KEYS:
        yield f"kafka.yaml: the declaration has the keys {sorted(kafka)}, it needs exactly {sorted(KAFKA_KEYS)}"
    for user in kafka["users"]:
        if user.keys() != {"name", *RATES} or any(user[key] > limit for key, limit in RATES.items()):
            yield f"kafka.yaml: the user {user['name']} needs both rates and no other key, and at most {RATES}"
    access = {}
    for acl in kafka["acls"]:
        if acl.keys() != ACL_KEYS:
            yield f"kafka.yaml: an ACL has the keys {sorted(acl)}, it needs exactly {sorted(ACL_KEYS)}"
        if acl.get("pattern") != "literal":
            yield f"kafka.yaml: the ACL on {acl['name']} covers more than its literal name"
        if acl["user"] != config["KAFKA_SASL_USERNAME"]:
            yield f"kafka.yaml: an ACL names the user {acl['user']}"
        access.setdefault((acl["type"], acl["name"]), set()).update(acl["operations"])
    wanted = {(kind, config[variable]): operations for variable, (kind, operations) in ACCESS.items()}
    if access != wanted:
        yield f"kafka.yaml: the ACLs grant {access}, the chart needs {wanted}"
    own = config["UNREAD_COUNT_TOPIC"]
    if [(topic["name"], topic["partitions"]) for topic in kafka["topics"]] != [(own, 1)]:
        yield "kafka.yaml: the service declares one topic, UNREAD_COUNT_TOPIC, with one partition"
    if not own.startswith(OWN_PREFIX):
        yield f"kafka.yaml: {own} does not begin with {OWN_PREFIX}, so it belongs to another service"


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
    findings = [*check_routes(config), *check_kafka(config), *check_chart_kafka(), *check_copies(), *check_event_types(config)]
    for finding in findings:
        print(f"check-platform-requests: {finding}", file=sys.stderr)
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
