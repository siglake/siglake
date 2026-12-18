#!/usr/bin/env bash
# pg_up.sh: a Postgres for the catalog tests on this node, kept under /data/pg.
# Asked for on 127.0.0.1 only; the password is made here and stays on the node.
# It answers in the clear and over TLS, with a certificate
# from an authority made here (/data/pg/ca.crt), which a program is given.
set -euo pipefail
if ! command -v initdb > /dev/null; then
  sudo dnf install -y -q postgresql17-server > /data/pg-install.log 2>&1
fi
if [ ! -d /data/pg/data ]; then
  mkdir -p /data/pg
  head -c 18 /dev/urandom | base64 | tr -d '/+=' > /data/pg/password
  chmod 600 /data/pg/password
  initdb -D /data/pg/data -U siglake --pwfile=/data/pg/password --auth-local=scram-sha-256 --auth-host=scram-sha-256 > /data/pg/initdb.log 2>&1
fi
if [ ! -s /data/pg/ca.crt ]; then
  # An authority of its own, and a certificate for this server signed by it.
  openssl req -x509 -newkey rsa:2048 -nodes -days 60 -keyout /data/pg/ca.key -out /data/pg/ca.crt -subj "/CN=siglake test authority" > /dev/null 2>&1
  openssl req -newkey rsa:2048 -nodes -keyout /data/pg/server.key -out /data/pg/server.csr -subj "/CN=localhost" > /dev/null 2>&1
  printf 'basicConstraints=CA:FALSE\nsubjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth\n' > /data/pg/server.ext
  openssl x509 -req -in /data/pg/server.csr -CA /data/pg/ca.crt -CAkey /data/pg/ca.key -CAcreateserial -days 60 -extfile /data/pg/server.ext -out /data/pg/server.crt > /dev/null 2>&1
  chmod 600 /data/pg/server.key /data/pg/ca.key
  pg_ctl -D /data/pg/data status > /dev/null 2>&1 && pg_ctl -D /data/pg/data -m fast -w stop > /dev/null
fi
if ! pg_ctl -D /data/pg/data status > /dev/null 2>&1; then
  pg_ctl -D /data/pg/data -l /data/pg/server.log -o "-c listen_addresses=127.0.0.1 -c port=5432 -c unix_socket_directories=/data/pg -c max_connections=400 -c ssl=on -c ssl_cert_file=/data/pg/server.crt -c ssl_key_file=/data/pg/server.key" -w start > /dev/null
fi
export PGPASSWORD="$(cat /data/pg/password)"
psql -h 127.0.0.1 -U siglake -d postgres -Atc "SELECT 1 FROM pg_database WHERE datname = 'siglake'" | grep -q 1 || psql -h 127.0.0.1 -U siglake -d postgres -qc "CREATE DATABASE siglake"
echo "postgres://siglake:$PGPASSWORD@127.0.0.1:5432/siglake" > /data/pg/url
chmod 600 /data/pg/url
psql -h 127.0.0.1 -U siglake -d siglake -Atc "SELECT 'PG-UP ' || current_setting('server_version') || ' fsync=' || current_setting('fsync') || ' synchronous_commit=' || current_setting('synchronous_commit') || ' ssl=' || current_setting('ssl')"
