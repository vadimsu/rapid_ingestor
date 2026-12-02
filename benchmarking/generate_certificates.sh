#!/usr/bin/env bash
set -euo pipefail

hn="${HOSTNAME:-localhost}"

if [ "$#" -ne 0 ]; then
        echo "Generating CA key & Certificate"
        openssl ecparam -name prime256v1 -genkey -noout -out mtls_ca.key
        openssl req -new -x509 -sha256 -key mtls_ca.key -out mtls_ca.crt \
                -days 1000 \
                -subj "/CN=rapid-ingestor-test-ca/O=rapid_ingestor/OU=RapidIngestor" \
                -addext "basicConstraints=critical,CA:TRUE,pathlen:1" \
                -addext "keyUsage=critical,keyCertSign,cRLSign"
fi

openssl ecparam -name prime256v1 -genkey -noout -out mtls_client.key
openssl ecparam -name prime256v1 -genkey -noout -out mtls_server.key
openssl req -new -sha256 -key mtls_client.key -out mtls_client.csr \
        -subj "/CN=rapid-ingestor-test-client/O=rapid_ingestor/OU=RapidIngestor"
openssl req -new -sha256 -key mtls_server.key -out mtls_server.csr \
        -subj "/CN=localhost/O=rapid_ingestor/OU=RapidIngestor"

openssl x509 -req -in mtls_client.csr -CA mtls_ca.crt -CAkey mtls_ca.key \
        -CAcreateserial -out mtls_client.crt -days 1000 -sha256 \
        -extfile <(printf '%s\n' \
                'basicConstraints=critical,CA:FALSE' \
                'keyUsage=critical,digitalSignature,keyEncipherment' \
                'extendedKeyUsage=clientAuth')
openssl x509 -req -in mtls_server.csr -CA mtls_ca.crt -CAkey mtls_ca.key \
        -CAcreateserial -out mtls_server.crt -days 1000 -sha256 \
        -extfile <(printf '%s\n' \
                'basicConstraints=critical,CA:FALSE' \
                'keyUsage=critical,digitalSignature,keyEncipherment' \
                'extendedKeyUsage=serverAuth' \
                'subjectAltName=DNS:localhost,IP:127.0.0.1')
