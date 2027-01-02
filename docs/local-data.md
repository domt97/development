# Local data: what survives a restart

| Service | Data | Where it is kept |
|---------|------|------------------|
| postgres | databases `store`, `inventory`, `cart`, `orders`, `customer`, Debezium's replication slots (`debezium_store_v2_slot`, `debezium_inventory_slot`, `debezium_orders_slot`, `debezium_cart_slot`), the publications and the connectors' heartbeat tables (`store.debezium_heartbeat`, `inventory.debezium_heartbeat`, `orders.debezium_heartbeat`, `cart.debezium_heartbeat`) | named volume `postgres_data` |
| zookeeper | Kafka cluster id, topic and broker metadata | named volumes `zookeeper_data`, `zookeeper_log` |
| kafka | topics, consumer offsets, Kafka Connect's connector configs, offsets and status (`_connect_*`), Schema Registry's `_schemas` | named volume `kafka_data` |
| redis | cache (append-only file); later the gateway's sessions and token sets (`spring:session:*`, `oms:gw:*`: these hold users' tokens) and auth-service's sign-in counters (`oms:auth:*`: no tokens) | named volume `redis_data` |
| keycloak | the `oms` realm (clients, users, roles, group `staff`, admin permissions), the signing keys and sessions, in an H2 file store; no stored events | named volume `keycloak_data` |
| kafka-connect, schemaregistry, kafka-ui | nothing of their own (state is in Kafka) | – |
| localstack | S3 objects, SQS messages, EventBridge rules | **not kept** (see below) |

Named volumes survive `docker compose stop/start/restart/down` and recreated containers. Only `docker compose down -v`
or `docker volume rm` deletes them (Compose prefixes them with the project name, e.g. `docker_kafka_data`).

## Resetting

Stop everything that talks to Kafka **first** (`docker compose --profile tools down`, and the services; without the profile
a running Kafka UI or Schema Registry is left behind;
`./apps.sh down` first for what runs in Docker, `local-apps.md`, or the network cannot be removed). A client
that keeps running while Kafka is replaced still uses the old cluster's metadata and writes to the new one: Kafka then
auto-creates Kafka Connect's and Schema Registry's internal topics with defaults (1 partition, `cleanup.policy=delete`),
and Kafka Connect refuses to start (see *Kafka Connect exits after a Kafka reset* below).

- **Kafka with ZooKeeper** (always together: they share a cluster id, one without the other fails with
  `InconsistentClusterIdException`):
  ```bash
  cd docker
  # keeps every volume (only down -v deletes them)
  docker compose --profile tools down --remove-orphans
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
  Then start the services. Postgres keeps the slots, so nothing is published twice and nothing
  written meanwhile is lost (`docs/connectors.md`, *First setup, and after a Kafka reset*).
- **Everything:** stop the services (`./apps.sh down` for those in Docker), `docker compose --profile tools down -v`, then `docker compose up -d` (the empty volume creates
  the databases again, `postgres/init/01-databases.sh`), Terraform in `infra/local`, and the connectors' first setup
  (`docs/connectors.md`: topics first, then start stores-, inventory-, order- and cart-service once, the four publication SQL files,
  register). Keycloak starts over too: the realm is imported again, with new signing keys (*Keycloak* below).

## Changing a Postgres setting

The settings are in `docker-compose.yml`, in the `command` of `postgres` (`max_connections`, `wal_level`, …). A changed one needs a new
container; the data, the slots and the publications stay in `postgres_data`. A plain `docker compose up -d` would also recreate
every other container whose definition changed (for instance Keycloak), so name the service. In this order, from `docker/`:

```bash
# 1. stop the services (./apps.sh down for those in Docker)
# 2. Kafka Connect first: a stopping Postgres waits until its WAL readers have everything
docker compose stop kafka-connect
docker compose stop -t 60 postgres
# 3. a new container with the new setting, on the same volume
docker compose up -d --wait postgres
docker exec postgres psql -U postgres -tAc "SHOW max_connections"
# 4. the connectors go on where their slots stopped. Connect needs up to a minute; then every connector and task must
#    be RUNNING before the services start
docker compose start kafka-connect
until curl -sf -o /dev/null localhost:9084/connectors; do sleep 2; done; sleep 10
curl -s 'localhost:9084/connectors?expand=status'
# 5. start the services
```

Nothing is lost while Connect is stopped: the slots keep the WAL. Forgot to stop Connect? Tested once: Postgres still shut down cleanly,
the connectors came back by themselves after about 10 seconds, and the last event was sent twice (consumers are idempotent).
Check that every connector and task is `RUNNING`.

**How many connections.** `max_connections` is 200. One of each service uses up to 80 (pools: stores 12, inventory 14, order 30,
customer 10, cart 14), each connector 1 or 2 (its WAL sender counts against `max_wal_senders` instead): 88 together, 168 with two of each
service. A bigger pool or another service: add it up again, and leave room for psql and an IDE. The services connect as the superuser here, so the
connections Postgres reserves for superusers do not keep one free for you.

## Memory

After a start the infrastructure takes about 2.6 GB of Docker's memory: Keycloak 0.8, Kafka Connect 0.7, LocalStack 0.55, Kafka 0.45, the rest
0.15. Kafka Connect grows to about 0.85 GB when it catches up after a stop. `docker stats --no-stream` shows it.

- **Heap sizes** are set in `docker-compose.yml` (`KAFKA_HEAP_OPTS` of `zookeeper`, `kafka` and `kafka-connect`). Without them the images
  reserve up to 512 MB, 1 GB and 2 GB, and a Java process hardly ever gives memory back. `OutOfMemoryError` in `docker logs <container>`: raise
  that container's `-Xmx` and `docker compose up -d <container>`, then check that every connector and task is `RUNNING`. These are local values,
  not production sizing.
- **Kafka UI and Schema Registry start only when named** (Compose profile `tools`), together about 0.6 GB. No service uses Schema Registry; Kafka UI only shows
  the topics:
  ```bash
  docker compose up -d kafka-ui     # http://localhost:8080
  docker compose stop kafka-ui
  ```
  `docker compose up -d` does not stop them: if they still run from before, `docker compose stop kafka-ui schemaregistry` once.

## Switching to these volumes (once)

ZooKeeper and Kafka used to keep their data in anonymous volumes, so the first start with this file gives them empty
volumes, on purpose (old topics are not kept). Postgres keeps its data. Use `down` first, not a plain `up -d`: `up -d`
recreates only `kafka` and `zookeeper`, and the still-running `kafka-connect` breaks its topics (below).

```bash
cd docker
# stop the services too (in Docker: ./apps.sh down)
docker compose --profile tools down --remove-orphans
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
docker compose stop kafka-connect kafka-ui schemaregistry
kt --describe --topic '_connect_offsets|_connect_status|_connect_configs|_schemas' | grep PartitionCount
#  wrong when Configs has no cleanup.policy=compact (or _connect_offsets has 1 partition instead of 25)
kt --delete --topic '_connect_offsets|_connect_status|_connect_configs|_schemas'
docker compose up -d kafka-connect
docker logs --since 3m kafka-connect 2>&1 | grep -E "Kafka Connect started|ERROR"
# PartitionCount: 25, cleanup.policy=compact
kt --describe --topic _connect_offsets | head -1
./kafka/create-topics.sh
./kafka-connect/register-connectors.sh
```

Then restart stores-, inventory-, order- and cart-service (their Kafka clients also hold the old metadata). A restarted container
keeps its old log: always read it with `--since`, or an old "Kafka Connect started" line looks like success.

## Keycloak

The local identity provider (ADR 0008 and ADR 0009 in oms-workspace): `http://localhost:8180`, realm `oms`, bound to 127.0.0.1 only.
Dev mode, no TLS, one node, known passwords: **local only**. Admin console `http://localhost:8180/admin` (master realm,
the bootstrap admin from the secrets file).

**Secrets.** `docker/keycloak/secrets/keycloak.env.example` (committed) holds working local values; a git-ignored
`keycloak.env` next to it overrides any of them. Compose reads both, in that order, and the container refuses to start
when a value is empty (`docker logs keycloak`).

**What is in the realm** (`docker/keycloak/realm-oms.json`). Access tokens live 5 minutes and carry the user's `sub`,
never merchant or store claims. Staff sign in on OMS's own form through auth-service, never on Keycloak's pages (ADR
0009): Keycloak's account pages (`account`, `account-console`) and the realm's own admin console
(`security-admin-console`; the bootstrap admin uses the master realm's) are off, and so is the password grant on the
built-in `admin-cli`. `oms-admin`'s sign-in page still accepts any user of the realm (open question 75).

| Client | Kind | Token audience | Notes |
|--------|------|----------------|-------|
| `oms-auth` | confidential, password grant only (auth-service's sign-in) | `oms-api` | scope `basic` only: `sub`, no name, email or roles |
| `oms-auth-admin` | confidential, client credentials only (auth-service's admin calls) | the admin API (`kc-admin-api`) | no admin role; one fine-grained permission (below) |
| `oms-gateway` | confidential, client credentials only (the gateway calling auth-service) | `oms-auth-internal` | never a user audience; no roles |
| `oms-admin` | public, PKCE S256 required, Keycloak's sign-in page | `oms-api` | redirect `http://localhost:8199/cb`; the only client whose tokens carry `platform-admin` (`realm_access.roles`) |
| `order-service`, `cart-service`, `ops` | client credentials only | `oms-internal` | for `/internal/**`; each called service names the clients it accepts |

**Rules in the realm** (BR-USR-09, BR-USR-10, BR-USR-12):
- password policy `length(12) and maxLength(128) and notUsername and passwordHistory(3) and passwordBlacklist(oms-common-passwords-v1.txt)`;
- usernames: 3–64 characters `a-z 0-9 . _ -`, not `service-account-…` (user profile); email and names optional;
  sign-in by email off;
- after 30 failed sign-ins a temporary lock (60 s, growing to at most 300 s; never permanent; the quick-login check off);
  a user already signed in keeps refreshing;
- no stored events and no event log listener (a failed sign-in would log the username typed); the admin API's
  `Password policy not met for user …` warning is kept at ERROR by `KC_LOG_LEVEL` in compose;
- session idle 35 minutes (the gateway's 30-minute idle ends a session first);
- refresh tokens rotate and are single-use (`revokeRefreshToken`, `refreshTokenMaxReuse: 0`; ADR 0009): each refresh
  answers a new refresh token. Reusing a rotated-out one is refused with `invalid_grant` and kills that sign-in's
  refresh chain: the newest refresh token is refused too, while Keycloak's user session stays for up to its idle timeout
  with no refresh token able to use it (smoke K3; an access token already issued stays valid until it expires).
  `/logout` with a refused token, the reused one (K3) or the newest one (K3b), then answers 204 and ends that session,
  as it does for a token rotated out by an ordinary refresh (K4): this is how oms-gateway cleans up after a refused refresh. Two callers refreshing one
  session at once therefore sign the user out: oms-gateway refreshes each session once at a time;
- a list of common passwords (BR-USR-09, `passwordBlacklist(oms-common-passwords-v1.txt)`): refused on create and on
  reset with `invalidPasswordBlacklistedMessage`, also in upper case (Keycloak compares in lower case). The file is
  `docker/keycloak/password-blacklists/oms-common-passwords-v1.txt`, mounted read-only at `/opt/keycloak/blacklists`
  (`KC_SPI_PASSWORD_POLICY__PASSWORD_BLACKLIST__BLACKLISTS_PATH`), outside `keycloak_data`; Keycloak does not start
  without it. It is SecLists `Passwords/Common-Credentials/Pwdb_top-1000000.txt` (MIT licence, notice in
  `LICENSE-SecLists` next to it), kept to printable ASCII entries of 12–128 characters, lower-cased and de-duplicated,
  without `$hex[…]` entries (29,926 entries). Keycloak keeps a list in memory by file name, and
  its Bloom filter refuses about 1 in 10,000 unlisted passwords by mistake. To change the list, use a new file name (`…-v2.txt`) in
  all four places: the file, the realm's `passwordPolicy`, the compose guard and smoke E1; then reset the volume. No password used by the repos (the local users',
  the smoke and IT passwords) may be on it.

**auth-service's admin right** (fine-grained admin permissions v2, client `admin-permissions`): `oms-auth-admin` may view
and manage members of the group `staff` (fixed id `00000000-0000-4000-b000-000000000001`) and create users into it —
nothing else. It cannot read or change a user outside `staff` (platform admins, service accounts), grant roles,
impersonate, or read clients. **Never put a platform admin in `staff`, and remove a user from `staff` before granting
`platform-admin`**; `smoke.sh` fails when the two overlap.

Users (password `OMS_LOCAL_USER_PASSWORD`, at least 12 characters), with fixed ids, so their `sub` stays the same after a
reset: `platform.admin` (`00000000-0000-4000-a000-000000000001`, role `platform-admin`, not in `staff`), `owner`
(`…0002`), `manager` (`…0003`), `staff` (`…0004`), all three in `staff`. Their memberships come from stores-service, not
from Keycloak. Self-registration on Keycloak's pages is off: new staff accounts are created by auth-service (sign-up
on OMS's form, once built); until then make one in the admin console (master admin), into the `staff` group, with a
password that meets the policy.

**Getting a token.**

```bash
cd docker
# staff: the password grant on oms-auth, as auth-service does; prints only the access token
TOKEN=$(./keycloak/get-token.sh oms-auth owner)
# a platform admin, through Keycloak's sign-in page (authorization code + PKCE)
TOKEN=$(./keycloak/get-token.sh oms-admin platform.admin)
# another staff user: the password is asked on the terminal (never an argument or a variable)
TOKEN=$(./keycloak/get-token.sh oms-auth some.handle)
# a service token
set -a; . keycloak/secrets/keycloak.env.example; [ -f keycloak/secrets/keycloak.env ] && . keycloak/secrets/keycloak.env; set +a
# the secret goes in on stdin, not on curl's command line
TOKEN=$(printf '%s' "$OPS_CLIENT_SECRET" | curl -sS --max-time 10 localhost:8180/realms/oms/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=ops --data-urlencode client_secret@- \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
```
An `oms-auth` token for `platform.admin` exists only here: auth-service refuses platform admins (BR-USR-13). Never paste
a token or a secret into a chat or a ticket. `./keycloak/smoke.sh` checks the realm (clients, rules, the admin
permission, lockout, the log) and the `MerchantMemberChanged` topic, prints only decoded claims and PASS/FAIL, and deletes
the throwaway `smoke-…` users it creates; `SMOKE_DEBUG=1` also prints the admin API statuses.

**The realm file is imported once**, when the realm does not exist yet (`Realm 'oms' already exists. Import skipped`
in the log after that). A changed `realm-oms.json`, or a changed secret or password in `keycloak.env`, reaches the realm
only after a reset; the bootstrap admin is the one value outside the realm.

**A new service client without a reset** (after pulling a realm file with a client your realm does not have, for example
`cart-service`): keeps your users and signing keys, and needs no restart. Only for clients that use nothing but client
credentials. A client that exists already is left as it is: a changed secret still needs the reset below.

```bash
cd docker
./keycloak/add-client.sh cart-service
```

Reset:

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
sessions and token sets in Redis (`spring:session:*` and `oms:gw:*` keys), which hold the old tokens.

Checks that change state, run by hand: restart without a reset (`docker compose restart keycloak`: the log says the import
was skipped, `smoke.sh` still passes); an empty value (`OPS_CLIENT_SECRET=` in `keycloak.env`, then
`docker compose up -d keycloak`: the container exits with code 1 and imports nothing; remove the line afterwards); a
local user password shorter than 12 characters (`OMS_LOCAL_USER_PASSWORD=short` in `keycloak.env`: the same); the
list of common passwords missing (mount an empty directory at `/opt/keycloak/blacklists`, for example in a throwaway
compose project: the container prints `…oms-common-passwords-v1.txt is missing or empty; not starting` and exits 1).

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
  uploads straight to `http://localhost:4566/localdev-store-products/…` with a presigned PUT from stores-service (from its
  container the host is `localhost.localstack.cloud`, the same LocalStack: `local-apps.md`). Compose
  sets `S3_SKIP_SIGNATURE_VALIDATION=0`, so LocalStack checks those URLs as AWS does: a wrong size, content type or tag,
  another key, a changed or expired URL → 403. Without it LocalStack accepts any presigned request.
- **By hand.** Ordinary aws CLI requests are not signature-checked locally (the keys are not checked), but the CLI needs
  some keys and a region:
  `AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=eu-west-1 aws --endpoint-url http://localhost:4566 s3 cp products.xlsx s3://localdev-store-products/<merchantId>/<storeId>/imports/products.xlsx`.
- **Cleanup.** Uploaded files carry the tag `purpose=import-upload`, and the lifecycle rule `expire-import-uploads` deletes
  them after `import_upload_retention_days` (7). Files copied by hand have no tag and are kept. LocalStack stores the rule;
  whether the community image actually expires objects is not verified, so do not rely on it locally.
