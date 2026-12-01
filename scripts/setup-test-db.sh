#!/usr/bin/env bash
# Drop and create the test database in the `database` service of the compose stack.
#
# Usage: setup-test-db.sh
# Reads DATABASE_URL (the test database, from .env.test through scripts/with-env.sh). Refuses, before it touches
# anything, a database whose name does not end in `_test` or holds a character outside `A-Za-z0-9_`: the reset drops
# the database. Then waits until the server of the `database` service accepts connections (10 attempts, 1 s apart)
# and runs `dropdb --if-exists --force` and `createdb` inside it. The compose command is $DOCKER_COMPOSE (default
# `docker compose`, which the Makefile exports); the role is the one the container was started with
# (POSTGRES_USER), not a value of the caller's shell. The migrations are applied afterwards by the Make target.
# Exit status: 0 success; 1 a step failed; 2 the database is not a test database, or the server is unreachable.
set -euo pipefail

attempts=10

[ -n "${DATABASE_URL-}" ] || { echo "setup-test-db.sh: DATABASE_URL is not set" >&2; exit 2; }

# The name of the database is the path of the URL without its query. Only a name ending in `_test` may be dropped.
database_path=${DATABASE_URL#*://}
database_path=${database_path%%\?*}
case $database_path in */*) database=${database_path#*/} ;; *) database='' ;; esac
case $database in
  ?*_test) ;;
  *)
    echo "setup-test-db.sh: refusing to reset the database '${database}': the name of a test database must end in _test" >&2
    exit 2
    ;;
esac
case $database in
  *[!A-Za-z0-9_]*)
    echo "setup-test-db.sh: refusing to reset the database '${database}': a test database name holds only A-Za-z0-9_" >&2
    exit 2
    ;;
esac

read -r -a compose <<<"${DOCKER_COMPOSE:-docker compose}"
in_database() {
  "${compose[@]}" exec -T database "$@"
}

ready=false
for attempt in $(seq 1 "$attempts"); do
  if in_database sh -c "pg_isready -q -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\"" >/dev/null 2>&1; then
    ready=true
    break
  fi
  echo "setup-test-db.sh: database not reachable (attempt $attempt of $attempts)" >&2
  [ "$attempt" -eq "$attempts" ] || sleep 1
done
$ready || { echo "setup-test-db.sh: the database did not accept connections after $attempts attempts" >&2; exit 2; }

# The name is validated above and reaches the shell of the container as an argument, never as text of the script.
in_database sh -c "dropdb -U \"\$POSTGRES_USER\" --if-exists --force \"\$0\"" "$database" || exit 1
in_database sh -c "createdb -U \"\$POSTGRES_USER\" \"\$0\"" "$database" || exit 1
