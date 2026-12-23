#!/usr/bin/env bash
# Generates the certificates and keys of the TLS tests: a CA, and a server and a client that it signs.
# Run it directly, not with `sh`: it needs the process substitution of Bash.
set -euo pipefail

cd "$(dirname "$0")"

openssl req -x509 -newkey rsa:2048 -nodes -keyout ca-key.pem -out ca.pem \
  -days 36500 -subj "/CN=otlp4j-test-ca"

openssl req -newkey rsa:2048 -nodes -keyout server-key.raw.pem -out server.csr \
  -subj "/CN=localhost"
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
  -days 36500 -out server-cert.pem \
  -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1")

openssl req -newkey rsa:2048 -nodes -keyout client-key.raw.pem -out client.csr \
  -subj "/CN=otlp4j-test-client"
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
  -days 36500 -out client-cert.pem

openssl pkcs8 -topk8 -nocrypt -in server-key.raw.pem -out server-key.pem
openssl pkcs8 -topk8 -nocrypt -in client-key.raw.pem -out client-key.pem

rm -f ca-key.pem ca.srl server.csr client.csr server-key.raw.pem client-key.raw.pem
