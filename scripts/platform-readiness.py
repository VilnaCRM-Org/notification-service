#!/usr/bin/env python3
"""Refuse to publish while the values of one environment of the VilnaCRM clusters are not complete.

Usage: scripts/platform-readiness.py --env test|prod

Reads deploy/chart/values.yaml with values-<env>.yaml on top, as Argo CD does, and asks for what the pods cannot start
without: the sealed URLs of Valkey, and the Kafka declaration switched on with the sealed password of its user for the
namespace of Kafka and for that of the service. No setting may hold a `<placeholder>`. It cannot open a sealed value, so
a value that was sealed for another cluster, namespace or name passes here and fails in the cluster.
Prints names of values, never a value. Needs PyYAML.
Exit status: 0 the values are complete; 1 a finding; 2 a usage error or a file that cannot be read.
"""

import argparse
import base64
import binascii
import re
import sys
from pathlib import Path

import yaml

CHART = Path(__file__).resolve().parent.parent / "deploy/chart"
PLACEHOLDER = re.compile(r"<[a-z][a-z0-9_-]*>", re.IGNORECASE)
# The key of the session, encrypted with the 4096-bit RSA key of the controller, and the tag of AES-GCM.
WRAPPED_KEY = 512
TAG = 16


def merged(base, over):
    """The values as Helm merges them: maps key by key, anything else is replaced."""
    if isinstance(base, dict) and isinstance(over, dict):
        return {**base, **{key: merged(base.get(key), value) for key, value in over.items()}}
    return over


def leaves(node, path=""):
    if isinstance(node, dict):
        for key, value in node.items():
            yield from leaves(value, f"{path}.{key}" if path else str(key))
    elif isinstance(node, list):
        for index, value in enumerate(node):
            yield from leaves(value, f"{path}.{index}")
    else:
        yield path, node


def is_sealed(value):
    """Whether the value has the form of `kubeseal --raw`: the length of the wrapped key, the key, the encrypted value."""
    try:
        blob = base64.b64decode(value, validate=True)
    except (binascii.Error, TypeError, ValueError):
        return False
    return blob[:2] == WRAPPED_KEY.to_bytes(2, "big") and len(blob) > 2 + WRAPPED_KEY + TAG


def findings(values):
    service = values["vilna-service"]
    kafka = service.get("kafka") or {}
    users = kafka.get("sealedUsers") or {}
    user = service["config"]["KAFKA_SASL_USERNAME"]
    if kafka.get("enabled") is not True:
        yield "vilna-service.kafka.enabled is not true: nobody would create the topic and the user"
    sealed = {"sealedValkeyUrls": values.get("sealedValkeyUrls")}
    for half in ("platform", "service"):
        sealed[f"vilna-service.kafka.sealedUsers.{half}.{user}"] = (users.get(half) or {}).get(user)
    seen = {}
    for name, value in sealed.items():
        if not value:
            yield f"{name} is empty: seal the value"
        elif not is_sealed(value):
            yield f"{name} is no output of kubeseal --raw"
        elif value in seen:
            # Sealing the same value twice never gives the same text, and each one opens in one place only.
            yield f"{name} is the same text as {seen[value]}: seal the value for each place"
        else:
            seen[value] = name
    for name, value in leaves(values):
        if isinstance(value, str) and PLACEHOLDER.search(value):
            yield f"{name} holds a placeholder"


def main():
    parser = argparse.ArgumentParser(description="Refuse to publish while the values of an environment are not complete.")
    parser.add_argument("--env", choices=("test", "prod"), required=True)
    environment = parser.parse_args().env
    try:
        base, over = (
            yaml.safe_load((CHART / name).read_text(encoding="utf-8"))
            for name in ("values.yaml", f"values-{environment}.yaml")
        )
        found = list(findings(merged(base, over)))
    except (OSError, yaml.YAMLError, AttributeError, KeyError, TypeError, ValueError) as error:
        print(f"platform-readiness: the values of {environment} cannot be read: {type(error).__name__}", file=sys.stderr)
        return 2
    for finding in found:
        print(f"platform-readiness: {environment}: {finding}", file=sys.stderr)
    if found:
        return 1
    print(f"platform-readiness: the values of {environment} are complete")
    return 0


if __name__ == "__main__":
    sys.exit(main())
