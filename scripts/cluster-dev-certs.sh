#!/usr/bin/env bash
# Short-lived identities for an isolated local rehearsal. Production nodes
# receive only their own private key and the required public trust material.
set -euo pipefail
if (( $# < 2 )); then
    echo 'usage: cluster-dev-certs.sh NEW_DIRECTORY NAME [NAME...]' >&2
    exit 2
fi
umask 077
mkdir -- "$1"
cd -- "$1"
shift
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 7 \
    -subj '/CN=ZeroMetrics development' -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign' -keyout ca.key -out ca.crt
for name in "$@"; do
    [[ "$name" =~ ^[a-z0-9][a-z0-9.-]*$ && "$name" != ca && ! -e "$name.key" ]] || exit 2
    openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
        -keyout "$name.key" -out request.csr -subj "/CN=$name"
    printf 'basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:%s\n' "$name" > extensions
    openssl x509 -req -days 6 -in request.csr -CA ca.crt -CAkey ca.key \
        -CAcreateserial -out "$name.crt" -extfile extensions
done
rm -f ca.key ca.srl request.csr extensions
