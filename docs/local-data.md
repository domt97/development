# Local data: what survives a restart

| Service | Data | Where it is kept |
|---------|------|------------------|
| postgres | databases `store`, `inventory`, `cart`, `orders`, Debezium's replication slots (`debezium_store_v2_slot`, `debezium_inventory_slot`), the publications and the connectors' heartbeat tables (`store.debezium_heartbeat`, `inventory.debezium_heartbeat`) | named volume `postgres_data` |
| zookeeper | Kafka cluster id, topic and broker metadata | named volumes `zookeeper_data`, `zookeeper_log` |
| kafka | topics, consumer offsets, Kafka Connect's connector configs, offsets and status (`_connect_*`), Schema Registry's `_schemas` | named volume `kafka_data` |
| redis | cache (append-only file); later the gateway's sessions, which hold users' tokens | named volume `redis_data` |
| keycloak | the `oms` realm (clients, users, roles), the signing keys, sessions and login events (7 days), in an H2 file store | named volume `keycloak_data` |
| kafka-connect, schemaregistry, kafka-ui | nothing of their own (state is in Kafka) | – |
| localstack | S3 objects, SQS messages, EventBridge rules | **not kept** (see below) |

Named volumes survive `docker compose stop/start/restart/down` and recreated containers. Only `docker compose down -v`
or `docker volume rm` deletes them (Compose prefixes them with the project name, e.g. `docker_kafka_data`).

## Resetting

Stop everything that talks to Kafka **first** (`docker compose down`, and stores-service / inventory-service). A client
that keeps running while Kafka is replaced still uses the old cluster's metadata and writes to the new one: Kafka then
auto-creates Kafka Connect's and Schema Registry's internal topics with defaults (1 partition, `cleanup.policy=delete`),
and Kafka Connect refuses to start (see *Kafka Connect exits after a Kafka reset* below).

- **Kafka with ZooKeeper** (always together: they share a cluster id, one without the other fails with
  `InconsistentClusterIdException`):
  ```bash
  cd docker
  # keeps every volume (only down -v deletes them)
  docker compose down --remove-orphans
  # docker volume ls for the names
  docker volume rm docker_kafka_data docker_zookeeper_data docker_zookeeper_log
  docker compose up -d
  # wait for "started", no ERROR
  docker logs --since 3m kafka-connect 2>&1 | grep -E "Kafka Connect started|ERROR"
  # before the connectors: the slots resume and would auto-create topics
  ./kafka/create-topics.sh
  # the new Kafka has no connector
  ./kafka-connect/register-connectors.sh
  ```
  Then start stores-service and inventory-service. Postgres keeps the slot, so nothing is published twice and nothing
  written meanwhile is lost (`docs/connectors.md`, *First setup, and after a Kafka reset*).
- **Everything:** stop the services, `docker compose down -v`, then `docker compose up -d` (the empty volume creates
  the databases again, `postgres/init/01-databases.sh`), Terraform in `infra/local`, and the connectors' first setup
  (`docs/connectors.md`: topics first, then start stores-service and inventory-service once, both publication SQL files,
  register). Keycloak starts over too: the realm is imported again, with new signing keys (*Keycloak* below).

## Switching to these volumes (once)

ZooKeeper and Kafka used to keep their data in anonymous volumes, so the first start with this file gives them empty
volumes, on purpose (old topics are not kept). Postgres keeps its data. Use `down` first, not a plain `up -d`: `up -d`
recreates only `kafka` and `zookeeper`, and the still-running `kafka-connect` breaks its topics (below).

```bash
cd docker
# stop stores-service and inventory-service too
docker compose down --remove-orphans
docker compose up -d
docker logs --since 3m kafka-connect 2>&1 | grep -E "Kafka Connect started|ERROR"
# topics first, with their partitions
./kafka/create-topics.sh
# Kafka is new: the connectors must be registered again
./kafka-connect/register-connectors.sh
# connector and task RUNNING
curl -s localhost:9084/connectors/postgres-cdc/status
```

Then start the services. The old anonymous volumes can be removed with `docker volume prune`.

## Kafka Connect exits after a Kafka reset

Symptoms: products or replies are written but nothing reaches Kafka; the slot shows `active = f`; the connector is
`UNASSIGNED`, or `curl localhost:9084/...` hangs or answers nothing; `docker ps -a` shows `kafka-connect` as
`Exited (1)` with `Topic '_connect_offsets' ... is required to have 'cleanup.policy=compact' ... found 'cleanup.policy=delete'`.
Cause: a client kept running while Kafka was replaced (above). Nothing is lost: the outbox rows are already deleted,
but the slots keep the WAL with their INSERTs, and the connectors publish them once they run again. Fix, from `docker/`:

```bash
alias kt='docker exec -e JMX_PORT= -e KAFKA_JMX_OPTS= kafka kafka-topics --bootstrap-server kafka:29092'
docker compose stop kafka-connect schemaregistry
kt --describe --topic '_connect_offsets|_connect_status|_connect_configs|_schemas' | grep PartitionCount
#  wrong when Configs has no cleanup.policy=compact (or _connect_offsets has 1 partition instead of 25)
kt --delete --topic '_connect_offsets|_connect_status|_connect_configs|_schemas'
docker compose up -d kafka-connect schemaregistry
docker logs --since 3m kafka-connect 2>&1 | grep -E "Kafka Connect started|ERROR"
# PartitionCount: 25, cleanup.policy=compact
kt --describe --topic _connect_offsets | head -1
./kafka/create-topics.sh
./kafka-connect/register-connectors.sh
```

Then restart stores-service and inventory-service (their Kafka clients also hold the old metadata). A restarted container
keeps its old log: always read it with `--since`, or an old "Kafka Connect started" line looks like success.

## Keycloak

The local identity provider (ADR 0008 in oms-workspace): `http://localhost:8180`, realm `oms`, bound to 127.0.0.1 only.
Dev mode, no TLS, one node, known passwords: **local only**. Admin console `http://localhost:8180/admin` (master realm,
the bootstrap admin from the secrets file).

**Secrets.** `docker/keycloak/secrets/keycloak.env.example` (committed) holds working local values; a git-ignored
`keycloak.env` next to it overrides any of them. Compose reads both, in that order, and the container refuses to start
when a value is empty (`docker logs keycloak`).

**What is in the realm** (`docker/keycloak/realm-oms.json`). Access tokens live 5 minutes and carry the user's `sub`,
never merchant or store claims.

| Client | Kind | Token audience | Notes |
|--------|------|----------------|-------|
| `oms-gateway` | confidential, sign-in (authorization code) | `oms-api` | redirect `http://localhost:5173/auth/login/oauth2/code/oms`; no `email` claim, no roles |
| `oms-admin` | public, PKCE S256 required | `oms-api` | redirect `http://localhost:8199/cb`; the only client whose tokens carry `platform-admin` (`realm_access.roles`) |
| `order-service`, `ops` | client credentials only | `oms-internal` | for `/internal/**` |

Users (password `OMS_LOCAL_USER_PASSWORD`), with fixed ids, so their `sub` stays the same after a reset:
`platform.admin` (`00000000-0000-4000-a000-000000000001`, role `platform-admin`), `owner` (`…0002`), `manager`
(`…0003`), `staff` (`…0004`). Their memberships come from stores-service, not from Keycloak. Self-registration is off.

**Getting a token.** No client allows the password grant.

```bash
cd docker
# a user, through the real sign-in (authorization code + PKCE); prints only the access token
TOKEN=$(./keycloak/get-token.sh oms-admin platform.admin)
# a service token
set -a; . keycloak/secrets/keycloak.env.example; [ -f keycloak/secrets/keycloak.env ] && . keycloak/secrets/keycloak.env; set +a
# the secret goes in on stdin, not on curl's command line
TOKEN=$(printf '%s' "$OPS_CLIENT_SECRET" | curl -sS --max-time 10 localhost:8180/realms/oms/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=ops --data-urlencode client_secret@- \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
```
Never paste a token or a secret into a chat or a ticket. `./keycloak/smoke.sh` checks the realm and the
`MerchantMemberChanged` topic and prints only decoded claims.

**The realm file is imported once**, when the realm does not exist yet (`Realm 'oms' already exists. Import skipped`
in the log after that). A changed `realm-oms.json`, or a changed secret or password in `keycloak.env`, reaches the realm
only after a reset; the bootstrap admin is the one value outside the realm. Reset:

```bash
cd docker
docker compose rm -sf keycloak
# the realm, its users and the signing keys; anything made by hand in the admin console is lost
docker volume rm docker_keycloak_data
docker compose up -d keycloak
# when "healthy" (about 30-60 s)
./keycloak/smoke.sh
```
The signing keys are new after a reset, so every issued token becomes invalid; once the gateway exists, also delete its
sessions in Redis (`spring:session:*` keys), which hold the old tokens.

Checks that change state, run by hand: restart without a reset (`docker compose restart keycloak`: the log says the import
was skipped, `smoke.sh` still passes); an empty value (`OPS_CLIENT_SECRET=` in `keycloak.env`, then
`docker compose up -d keycloak`: the container exits with code 1 and imports nothing; remove the line afterwards).

Use `localhost`, not `127.0.0.1`, in the browser: the redirects are registered for `localhost`. Browser cookies ignore
ports, so every app on `localhost` shares one cookie space.

## LocalStack

The community image keeps nothing: after LocalStack restarts, run `terraform apply` in `docker/infra/local` to recreate
the bucket (with its CORS and lifecycle rules), queue and schedule (objects uploaded to S3 are gone).

After pulling a change to the LocalStack environment or the Terraform provider pin (e.g. `S3_SKIP_SIGNATURE_VALIDATION`,
`< 5.86.0`): `docker compose up -d localstack` (recreates the container: S3 objects are lost), then in
`docker/infra/local` `terraform init -upgrade` (the lock file changed) and `terraform apply`.

**Product import files** (BR-CAT-16, BR-CAT-17) live in `localdev-store-products` at `{merchantId}/{storeId}/imports/{fileName}`.

- **From the browser.** oms-web (origins in `web_origins`, default `http://localhost:5173` and `http://127.0.0.1:5173`)
  uploads straight to `http://localhost:4566/localdev-store-products/…` with a presigned PUT from stores-service. Compose
  sets `S3_SKIP_SIGNATURE_VALIDATION=0`, so LocalStack checks those URLs as AWS does: a wrong size, content type or tag,
  another key, a changed or expired URL → 403. Without it LocalStack accepts any presigned request.
- **By hand.** Ordinary aws CLI requests are not signature-checked locally (the keys are not checked), but the CLI needs
  some keys and a region:
  `AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=eu-west-1 aws --endpoint-url http://localhost:4566 s3 cp products.xlsx s3://localdev-store-products/<merchantId>/<storeId>/imports/products.xlsx`.
- **Cleanup.** Uploaded files carry the tag `purpose=import-upload`, and the lifecycle rule `expire-import-uploads` deletes
  them after `import_upload_retention_days` (7). Files copied by hand have no tag and are kept. LocalStack stores the rule;
  whether the community image actually expires objects is not verified, so do not rely on it locally.
