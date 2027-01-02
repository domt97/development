# development — local infrastructure of the OMS

Part of the OMS. System-wide map and rules: **`oms-workspace`**
(https://github.com/domt97/oms-workspace — `CLAUDE.md`, `architecture/`). This repo has no application code: it is the
local stack the services run against, and the only place where Kafka topics, Debezium connectors and LocalStack
resources are defined today.

## Owns

| Path | Contains |
|------|----------|
| `docker/docker-compose.yml` | Kafka + Zookeeper, Kafka Connect with Debezium (9084), Postgres 16 (5432, DBs `store`, `inventory`, `cart`, `orders`, `customer`), Redis (6379), Keycloak (8180, 127.0.0.1 only), LocalStack; only when named: Kafka UI (8080), Schema Registry (9085) (`docs/local-data.md`, *Memory*) |
| `docker/docker-compose.apps.yml`, `docker/apps.sh` | The OMS backend services as containers, a compose project of their own: `docs/local-apps.md` |
| `docker/postgres/init/01-databases.sh` | Creates the service databases (`store`, `inventory`, `cart`, `orders`, `customer`) on a fresh volume; idempotent, run it by hand on an existing one |
| `docker/kafka/create-topics.sh` | Message topics with their partition count and config: stock commands and replies (ADR 0006), checkout (ADR 0007), `ProductCreated` / `ProductUpdated`, the compacted `MerchantMemberChanged` (ADR 0008); not the DLTs (services) or Debezium heartbeat topics |
| `docker/keycloak/realm-oms.json` | Keycloak realm `oms` (ADR 0008, ADR 0009): clients `oms-auth`, `oms-auth-admin`, `oms-gateway`, `oms-admin`, `order-service`, `cart-service`, `ops`; role `platform-admin`; group `staff`; the admin permission of `oms-auth-admin` (staff only); password policy with the common-password list, brute force, single-use refresh tokens, user profile; four local users with fixed ids |
| `docker/keycloak/get-token.sh`, `smoke.sh`, `add-client.sh` | A user's access token (`oms-auth` password grant for staff, `oms-admin` PKCE for platform admins); the realm and topic checks; a new service client into an existing realm |
| `docker/keycloak/password-blacklists/oms-common-passwords-v1.txt` | BR-USR-09's list of common passwords (the realm's `passwordBlacklist`), mounted read-only into Keycloak; source and how to change it: `docs/local-data.md`, *Keycloak* |
| `docker/keycloak/secrets/keycloak.env.example` | Keycloak's local secrets and passwords (committed, local only); `keycloak.env` overrides it |
| `docker/kafka-connect/connectors/*.json` | Connector configs: `postgres-cdc` (stores-service outbox), `inventory-outbox-cdc`, `order-outbox-cdc`, `cart-outbox-cdc` |
| `docker/kafka-connect/sql/*.sql` | Publications and heartbeat tables per database |
| `docker/kafka-connect/register-connectors.sh` | Applies every connector config and waits until it is RUNNING |
| `docker/infra/local/*.tf` | Terraform for LocalStack: S3 bucket (with browser-upload CORS and a lifecycle rule for uploaded import files), SQS queue, EventBridge rule and target |
| `docs/connectors.md` | Connector setup, WAL and replication slots, verify steps, runbooks, how to change a connector |
| `docs/local-data.md` | What survives a restart, how to reset, memory, changing a Postgres setting, recovering Kafka Connect, Keycloak (tokens, reset) |

## Changing things — checklist

Read the matching section of `docs/connectors.md` or `docs/local-data.md` first; they hold the order of steps.

1. **New topic**: add it to `docker/kafka/create-topics.sh` with its partitions and config (`ensure_topic`). Topic name = message type (workspace system rule 8).
   Never add partitions to an existing topic: keys move and their order breaks.
2. **Connector change** (a new outbox column placed as header or field, a new table): follow *Changing an outbox
   connector* in `docs/connectors.md` — the service migration goes first, the connector second. Connectors are never
   deleted (that drops their offsets). A RUNNING status only means the config was accepted: finish with the **Verify**
   step of that connector.
3. **New AWS resource**: Terraform in `docker/infra/local`, with its dead-letter queue when it is a queue (the existing
   `reservation_expire_queue` has none yet). Then the service config that uses it. LocalStack keeps nothing: after it restarts, `terraform apply` again.
4. **Compose change** (image version, port, volume, a Postgres setting): check `docs/local-data.md`; a renamed or removed volume loses
   Kafka offsets, connector state or the Postgres replication slots.
5. **A service in Docker**: a Java 17 service gets a `Dockerfile` and `.dockerignore` like stores-service's; then its entry in `docker-compose.apps.yml`
   and in `SERVICES` of `apps.sh`, and the table in `docs/local-apps.md`. A literal in its `application-localdev.yaml` is overridden only by the
   variable named after the property (`app.clients.stores.base-url` → `APP_CLIENTS_STORES_BASE_URL`), not by the one in `application.yaml`.
   Java 21 with Spring Boot 4: like oms-gateway's. A service others call gets a `<NAME>_HOST` in their addresses (for one that runs in the IDE).
   oms-web is not there: it has no jar and needs its own proxy on port 5173, so another Dockerfile and a change in `apps.sh`.
6. **Docs**: a changed step, port or resource name is updated in `docs/` here in the same PR, and in
   `oms-workspace/architecture/` (`system-overview.md`, `integration.md`) when another repo depends on it.

Cross-repo order for these changes: workspace skills `change-event` and `add-aws-resource`.

## Verify

There is no CI in this repo. A change is checked by running it: `cd docker && docker compose up -d`, then the steps of
*First setup, and after a Kafka reset* in `docs/connectors.md`, then the **Verify** step of each connector touched.
A change to Keycloak (compose service, realm file, image) is checked with `./keycloak/smoke.sh` and the manual checks
in `docs/local-data.md`, *Keycloak* (restart, an empty value, reset). Say plainly which of these were run and which were not.

## Git workflow

`master` only: branch from `master` (`feat/...`, `fix/...`, `docs/...`) and open PRs into `master`.

## Pitfalls

- Secrets: only `docker/kafka-connect/secrets/*.example` and `docker/keycloak/secrets/*.example` are committed. Never commit a
  filled-in secrets file. The Keycloak example holds working **local-only** values; never reuse them elsewhere.
- One Postgres server holds every service database (`store`, `inventory`, `cart`, `orders`, `customer`), so they share one WAL: a stopped or idle connector keeps WAL from being
  removed and can fill the disk (`docs/connectors.md`, *WAL, replication slots and the heartbeat*).
- `store.`, `inventory.`, `orders.` and `cart.debezium_heartbeat` are created by the SQL scripts here, not by the
  services' Flyway migrations.
- Topic sizes here (6 partitions, 14 days, the compaction settings of `MerchantMemberChanged`) are local values, not production sizing.
- Keycloak imports `realm-oms.json` only when the realm does not exist: a changed realm file or a changed secret needs a
  volume reset; the exception is a new service client (`keycloak/add-client.sh`; `docs/local-data.md`, *Keycloak*).
  auth-service's integration tests hold byte-equal copies of `realm-oms.json` and the password list: after a change here,
  copy them again in an auth-service PR, a new secret also into its `KeycloakContainers`. Keycloak is infrastructure with its own H2 store, not an OMS service database.
  It listens on 127.0.0.1 only, because its passwords are known. On an image bump, re-check the healthcheck, `get-token.sh`'s
  login-form parsing and the realm field names, then run `smoke.sh` (the password grant is removed in OAuth 2.1: check
  it still works). Never put a platform admin in the `staff` group: `oms-auth-admin` (auth-service) manages every member
  of it. The `admin-permissions` client in the realm file is Keycloak's own export: change the permission in a running
  realm, export it (partial export with clients) and copy it back, rather than writing it by hand. Keycloak events stay
  off (they log usernames); `smoke.sh` is bash-3.2-safe: never put quoted JSON inside `"$(...)"`.
- `localstack/localstack.sh` is not part of any setup step; Terraform creates the LocalStack resources.
- The aws provider is pinned `< 5.86.0` (`main.tf`): newer versions never finish creating the bucket lifecycle rule against
  LocalStack 3.8.1. Lift the pin only together with a LocalStack upgrade, after `terraform apply` twice gives an empty second plan.
- `S3_SKIP_SIGNATURE_VALIDATION=0` (compose) makes LocalStack check presigned URLs; ordinary signed requests are still not
  checked. A real environment needs its own bucket CORS origins, the lifecycle rule and the signer's IAM
  (`docs/local-data.md`, *LocalStack*).
