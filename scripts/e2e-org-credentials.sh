#!/usr/bin/env bash
# Make the credentials of one run of the org suite and sign the tokens of its principals (ADR 0033, D8).
#
# Usage: scripts/e2e-org-credentials.sh init
#        scripts/e2e-org-credentials.sh token <principal>
#
# Environment: ORG_E2E_RUN_DIR, the run directory below target/ (created by `scripts/e2e-org.sh up`), where the
# files of the run live; JWT_ISSUER, JWT_AUDIENCE and JWT_CALLER_AUDIENCE (the gateway's defaults).
#   init   writes into the run directory: jwt-private.pem (an RSA key, mode 0600), jwt-public-keys.pem (the public
#          half, the gateway's JWT_PUBLIC_KEYS_FILE), kafka-password (the SCRAM password of the run, mode 0600) and
#          principals.env (the user ids of user A, user B and user C, fixed for the run). It signs no token.
#   token  prints one RS256 token of a principal on standard output and writes no file. The principals are user-a
#          user-b and user-c (ROLE_USER, a user id of principals.env as the subject; user-c is the user whose session
#          scenario 6 revokes, so that no other scenario depends on it), org-admin, org-operator and org-nobody
#          (ROLE_SERVICE, the name as the subject). The claims are iss, aud, sub, sid, jti, roles, iat, nbf and an exp ten minutes
#          after iat, below the 900 s that the gateway accepts. Under CI it prints `::add-mask::<token>` on standard
#          error, so that the token is masked in the log of the job; the caller must pass standard error on (a
#          capture of it would keep the mask from the runner). `init` masks the SCRAM password the same way.
# Nothing is written outside target/, and no key or token is committed. Needs: openssl.
# Exit status: 0 success; 2 usage error, a missing tool, a missing file of the run or a failed signature.
set -euo pipefail

lifetime=600 # seconds; the gateway refuses more than 900

usage() {
  echo "usage: scripts/e2e-org-credentials.sh init | token user-a|user-b|user-c|org-admin|org-operator|org-nobody" >&2
}

fail() {
  echo "e2e-org-credentials: $*" >&2
  exit 2
}

require_run_dir() {
  [[ -n "${ORG_E2E_RUN_DIR:-}" ]] || fail "ORG_E2E_RUN_DIR is not set"
  [[ "${ORG_E2E_RUN_DIR}" == /*/target/* ]] || fail "ORG_E2E_RUN_DIR must be an absolute path below target/"
  [[ -d "${ORG_E2E_RUN_DIR}" ]] || fail "${ORG_E2E_RUN_DIR} is not a directory"
}

# json_escape <text>: the text as the inside of a JSON string.
json_escape() {
  local text="$1"
  text="${text//\\/\\\\}"
  text="${text//\"/\\\"}"
  printf '%s' "${text}"
}

base64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }

# user_id: a UUID of version 7 (the time in milliseconds, then random bits), as IAM and the service read ids.
user_id() {
  local random time
  random="$(openssl rand -hex 10)"
  time="$(printf '%012x' $(($(date +%s) * 1000)))"
  printf '%s-%s-7%s-8%s-%s' "${time:0:8}" "${time:8:4}" "${random:0:3}" "${random:3:3}" "${random:6:12}"
}

init() {
  require_run_dir
  command -v openssl >/dev/null || fail "openssl is required"
  local dir="${ORG_E2E_RUN_DIR}"
  (
    umask 077
    openssl genrsa -out "${dir}/jwt-private.pem" 2048 2>/dev/null || fail "could not generate the key"
    openssl rand -hex 24 >"${dir}/kafka-password" || fail "could not generate the SCRAM password"
  )
  openssl rsa -in "${dir}/jwt-private.pem" -pubout -out "${dir}/jwt-public-keys.pem" 2>/dev/null \
    || fail "could not export the public key"
  chmod 0644 "${dir}/jwt-public-keys.pem"
  if [[ -n "${CI:-}" ]]; then
    printf '::add-mask::%s\n' "$(<"${dir}/kafka-password")" >&2
  fi
  printf 'ORG_E2E_USER_A_ID=%s\nORG_E2E_USER_B_ID=%s\nORG_E2E_USER_C_ID=%s\n' "$(user_id)" "$(user_id)" "$(user_id)" >"${dir}/principals.env"
  chmod 0644 "${dir}/principals.env"
}

# principal_of <principal>: prints "<subject> <role>".
principal_of() {
  local ORG_E2E_USER_A_ID ORG_E2E_USER_B_ID ORG_E2E_USER_C_ID
  case "$1" in
    user-a | user-b | user-c)
      [[ -f "${ORG_E2E_RUN_DIR}/principals.env" ]] || fail "${ORG_E2E_RUN_DIR}/principals.env is missing: run init first"
      # shellcheck disable=SC1091 # the file is written by `init`
      source "${ORG_E2E_RUN_DIR}/principals.env"
      case "$1" in
        user-a) printf '%s ROLE_USER' "${ORG_E2E_USER_A_ID}" ;;
        user-b) printf '%s ROLE_USER' "${ORG_E2E_USER_B_ID}" ;;
        *) printf '%s ROLE_USER' "${ORG_E2E_USER_C_ID}" ;;
      esac
      ;;
    org-admin | org-operator | org-nobody) printf '%s ROLE_SERVICE' "$1" ;;
    *)
      usage
      exit 2
      ;;
  esac
}

token() {
  require_run_dir
  command -v openssl >/dev/null || fail "openssl is required"
  local principal subject role issuer audience caller_audience now header payload signature
  [[ -f "${ORG_E2E_RUN_DIR}/jwt-private.pem" ]] || fail "${ORG_E2E_RUN_DIR}/jwt-private.pem is missing: run init first"
  principal="$(principal_of "$1")" || exit 2
  subject="${principal% *}"
  role="${principal#* }"
  issuer="${JWT_ISSUER:-vilnacrm-user-service}"
  audience="${JWT_AUDIENCE:-vilnacrm-api}"
  caller_audience="${JWT_CALLER_AUDIENCE:-vilnacrm-iam}"
  now="$(date +%s)"
  header="$(printf '%s' '{"alg":"RS256","typ":"JWT"}' | base64url)"
  payload="$(printf '{"iss":"%s","aud":["%s","%s"],"sub":"%s","sid":"%s-session","jti":"%s-%s","roles":["%s"],"iat":%s,"nbf":%s,"exp":%s}' \
    "$(json_escape "${issuer}")" "$(json_escape "${audience}")" "$(json_escape "${caller_audience}")" "${subject}" "${subject}" "${subject}" "$(openssl rand -hex 8)" \
    "${role}" "${now}" "${now}" "$((now + lifetime))" | base64url)"
  signature="$(printf '%s.%s' "${header}" "${payload}" | openssl dgst -sha256 -sign "${ORG_E2E_RUN_DIR}/jwt-private.pem" | base64url)" \
    || fail "could not sign the token of $1"
  [[ -n "${signature}" ]] || fail "could not sign the token of $1"
  if [[ -n "${CI:-}" ]]; then
    printf '::add-mask::%s.%s.%s\n' "${header}" "${payload}" "${signature}" >&2
  fi
  printf '%s.%s.%s\n' "${header}" "${payload}" "${signature}"
}

case "${1:-}" in
  init)
    [[ $# -eq 1 ]] || { usage; exit 2; }
    init
    ;;
  token)
    [[ $# -eq 2 ]] || { usage; exit 2; }
    token "$2"
    ;;
  *)
    usage
    exit 2
    ;;
esac
