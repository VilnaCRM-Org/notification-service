#!/usr/bin/env bash
# Run one node of the three-master Valkey Cluster of the compose stacks (ADR 0030) and bootstrap it.
#
# Usage: valkey-cluster-node.sh
#
# The compose services valkey-1 to valkey-3 and valkey-host-1 to valkey-host-3 run this script in the image of
# Valkey. Every node assigns itself its third of the 16384 slots, and meets its peers, so the
# three nodes form the cluster without a one-shot service. The healthcheck of the services passes when the node
# reports `cluster_state:ok`, three known nodes and three masters.
# Environment:
#   VALKEY_NODE_INDEX         1, 2 or 3: the third of the slots this node owns (required)
#   VALKEY_PORT               the client port; the bus port is the client port plus 10000 (default 6379)
#   VALKEY_ANNOUNCE_HOSTNAME  the host name that clients are told to connect to (required)
#   VALKEY_PEERS              the other two nodes as `name:port` words, resolved by the compose network (required)
# The nodes run with cluster-require-full-coverage no: a cluster that has no replica of a master stops serving
# every slot, those of the live masters included, once one master has been down for the node timeout, unless this
# is switched off. With it off, only the owners whose slots lie on the failed master see errors (ADR 0030).
# A node that cannot reach a majority of the masters still refuses requests: that is a rule of the cluster.
# Nothing here is a secret: the cluster is for local development and tests and is not reachable from outside.
# Exit status: the status of valkey-server; non-zero at once when a variable is missing or invalid.
set -euo pipefail

index=${VALKEY_NODE_INDEX:?VALKEY_NODE_INDEX is required}
hostname=${VALKEY_ANNOUNCE_HOSTNAME:?VALKEY_ANNOUNCE_HOSTNAME is required}
peers=${VALKEY_PEERS:?VALKEY_PEERS is required}
port=${VALKEY_PORT:-6379}

case "${index}" in
  1) first=0 last=5460 ;;
  2) first=5461 last=10922 ;;
  3) first=10923 last=16383 ;;
  *)
    echo "valkey-cluster-node: VALKEY_NODE_INDEX must be 1, 2 or 3" >&2
    exit 2
    ;;
esac

cli() { valkey-cli -p "${port}" "$@"; }

resolve() { # <name>: print the IPv4 address once the network resolves it (the node binds IPv4 only, and a
  # host name such as localhost may resolve to ::1 first)
  local address=''
  until address=$(getent ahostsv4 "$1" | awk 'NR == 1 { print $1 }') && [[ -n "${address}" ]]; do
    sleep 0.5
  done
  printf '%s\n' "${address}"
}

bootstrap() {
  until [[ "$(cli ping 2>/dev/null || true)" == PONG ]]; do
    sleep 0.2
  done
  # A restart keeps the slots in nodes.conf and the command then fails harmlessly: the slots are already this node's.
  cli cluster addslotsrange "${first}" "${last}" > /dev/null 2>&1 || true
  local peer address
  for peer in ${peers}; do
    address=$(resolve "${peer%:*}")
    cli cluster meet "${address}" "${peer##*:}" > /dev/null
  done
}

bootstrap &

exec valkey-server \
  --port "${port}" \
  --bind 0.0.0.0 \
  --protected-mode no \
  --dir /data \
  --appendonly yes \
  --appendfsync everysec \
  --cluster-enabled yes \
  --cluster-config-file /data/nodes.conf \
  --cluster-node-timeout 5000 \
  --cluster-require-full-coverage no \
  --cluster-preferred-endpoint-type hostname \
  --cluster-announce-hostname "${hostname}" \
  --cluster-announce-port "${port}" \
  --cluster-announce-bus-port "$((port + 10000))"
