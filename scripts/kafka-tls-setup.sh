#!/usr/bin/env bash
# Write the certificates of the TLS test broker (the compose service kafka-tls) into /certs.
#
# Usage: kafka-tls-setup.sh
#
# The compose service kafka-tls-setup runs this script once, in the image of the broker, and kafka-tls waits for
# it. It writes into /certs, which is target/kafka-tls on the host:
#   ca.pem             the self-signed certificate authority that signed the certificate of the broker
#   other-ca.pem       a second, unrelated authority: a CA file that does not match the broker
#   server.p12         the keystore of the broker (its certificate and key, and the authority above)
# The private key of each authority stays in a temporary directory and is deleted with it. Nothing here is a secret
# of a deployment: the files exist for the tests of the private-CA connection and live below target/.
# Existing files are kept, so that a broker that already runs keeps the certificate it loaded.
# Exit status: 0 success; non-zero when openssl fails.
set -euo pipefail

certs=${CERTS_DIR:-/certs}
password=changeit # also in docker-compose.yml, which gives it to the broker
work=$(mktemp -d)
trap 'rm -rf "${work}"' EXIT

if [[ -f ${certs}/ca.pem && -f ${certs}/other-ca.pem && -f ${certs}/server.p12 ]]; then
  echo "the certificates exist in ${certs}"
  exit 0
fi

new_authority() { # <name> <common name>
  openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=$2" \
    -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -keyout "${work}/$1.key" -out "${work}/$1.pem" 2>/dev/null
}

new_authority ca 'notification-service test CA'
new_authority other-ca 'notification-service unrelated test CA'

openssl req -new -newkey rsa:2048 -nodes -subj '/CN=kafka-tls' \
  -keyout "${work}/server.key" -out "${work}/server.csr" 2>/dev/null
printf '%s\n' \
  'basicConstraints=critical,CA:FALSE' \
  'keyUsage=critical,digitalSignature,keyEncipherment' \
  'extendedKeyUsage=serverAuth' \
  'subjectAltName=DNS:kafka-tls,DNS:localhost,IP:127.0.0.1' >"${work}/server.ext"
openssl x509 -req -days 3650 -in "${work}/server.csr" -CA "${work}/ca.pem" -CAkey "${work}/ca.key" \
  -CAcreateserial -extfile "${work}/server.ext" -out "${work}/server.pem" 2>/dev/null
openssl pkcs12 -export -name kafka -in "${work}/server.pem" -inkey "${work}/server.key" \
  -certfile "${work}/ca.pem" -passout "pass:${password}" -out "${work}/server.p12"

install -m 0644 "${work}/ca.pem" "${work}/other-ca.pem" "${work}/server.p12" "${certs}/"
echo "wrote the certificates to ${certs}"
