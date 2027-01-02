# The services in Docker

`docker/apps.sh` runs the OMS backend services as containers next to the infrastructure of `docker-compose.yml`. Local only: known
passwords, no TLS, ports on 127.0.0.1. Running a service from the IDE or with `./gradlew bootRun` still works as before.

| Service | API | Actuator | Memory limit |
|---------|-----|----------|--------------|
| stores-service | 8048 | 9048 | 768 MB |
| inventory-service | 8058 | 9058 | 512 MB |
| order-service | 8068 | 9068 | 512 MB |
| oms-gateway | 8078 | 9078 | 512 MB |
| auth-service | 8088 | 9088 | 512 MB |
| customer-service | 8098 | 9098 | 512 MB |
| cart-service | 8108 | 9108 | 512 MB |

oms-web is not in Docker: `npm run dev` as before, it calls the gateway on `localhost:8078` either way.

**Before the first run, give Docker Desktop 8 GB of memory** (Settings, Resources): the infrastructure uses 2.6 to 2.9 GB (`local-data.md`, *Memory*) and the
seven services about 2.4 GB while they answer reads; their limits above add up to 3.8 GB. That leaves little room: stop Kafka UI and Schema Registry
when all seven are busy (`local-data.md`, *Memory*). Short of memory, Linux kills one of the largest processes, for example Keycloak or Kafka Connect.
With less than 8 GB the script refuses more than three services (`OMS_SKIP_MEMORY_CHECK=1` starts them anyway).

## Use

```bash
cd docker
docker compose up -d     # the infrastructure, if it is not running, and once after an update of this repo; after a LocalStack restart also terraform apply (local-data.md)
./apps.sh up             # all services: builds the jars and images from what is checked out, starts, waits until healthy
./apps.sh up cart-service oms-gateway   # only these (again, after a code change)
docker logs -f stores-service
./apps.sh down           # removes these containers only; infrastructure and data stay
```

- **It uses the same databases as before** and applies new Flyway migrations at start, like a start from the IDE. Check which branch
  is checked out before you run it.
- **One service in the IDE, the rest in Docker**: start it in the IDE first, then `./apps.sh up`. The script sees its port in use, leaves
  it there and points the containers at it. When it moves into Docker or out of it, run `./apps.sh up` again
  (or name the services that call it, for stores-service `./apps.sh up oms-gateway cart-service order-service`, for order-service
  `./apps.sh up oms-gateway cart-service`; the moved service itself only when it moves into Docker).
- **One place per service**: `docker stop <service>` before you start it in the IDE. A second inventory-service, order-service or
  cart-service would take part of the Kafka messages.
- The repos are expected next to this one; otherwise set `OMS_REPOS=/path/to/the/folder`. If the infrastructure runs in another
  Docker network than `docker_default`, set `OMS_INFRA_NETWORK`.
- After a code change run `./apps.sh up` again: only what changed is rebuilt. An import that is running is cut off.
- **A service `exited (1)` while the others are healthy**: read `docker logs <service>`, then `./apps.sh up` again. Containers are not restarted
  by themselves. inventory-service, for example, ends when LocalStack does not answer at its start,
  and the services that read Kafka (inventory-, order- and cart-service) when the `kafka` container is not running (`apps.sh` checks only Postgres).
- **LocalStack keeps nothing after a restart**: without `terraform apply` the bucket is missing and imports fail, although the service is healthy.

## How it fits together

- **The jar is built outside Docker**, so the GitHub token for oms-core never gets near an image, and the local `../oms-core` is used.
- **Addresses**: inside a container `localhost` is the container itself, so the compose file passes `postgres:5432`, `kafka:29092`, `redis` and `keycloak:8080`.
  The token issuer stays `http://localhost:8180/realms/oms`: it is only compared with the token, never called.
- **Import upload links** are opened by the browser and by the service, so they use a name that works for both:
  `localhost.localstack.cloud`. For the browser it is public DNS for 127.0.0.1, for the container an `extra_hosts` entry. Without
  internet, or behind a router that blocks such answers, add `127.0.0.1 localhost.localstack.cloud` to `/etc/hosts`.
- **Excel imports**: two at once with this memory limit; one more waits up to 40 s, then gets a 503.
- **Stopping** may take up to 60 s (`stop_grace_period`), usually a few seconds. auth-, customer- and cart-service and the gateway finish
  running requests first; stores-, inventory- and order-service cut them off.
- **Client secrets**: a value changed in `docker/keycloak/secrets/keycloak.env` (local-data.md) reaches its service through `apps.sh`.
