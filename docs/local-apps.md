# The services in Docker

`docker/apps.sh` runs OMS services as containers next to the infrastructure of `docker-compose.yml`. Local only: known
passwords, no TLS, ports on 127.0.0.1. Running a service from the IDE or with `./gradlew bootRun` still works as before.

| Service | API | Actuator | Memory limit |
|---------|-----|----------|--------------|
| stores-service | 8048 | 9048 | 768 MB |

The other services are not in Docker yet: run them as before. They reach stores-service on `localhost:8048` either way.

## Use

```bash
cd docker
docker compose up -d     # the infrastructure, if it is not running; after a LocalStack restart also terraform apply (local-data.md)
./apps.sh up             # builds the jars and images from what is checked out, starts, waits until healthy
docker logs -f stores-service
./apps.sh down           # removes these containers only; infrastructure and data stay
```

- **It uses the same databases as before** and applies new Flyway migrations at start, like a start from the IDE. Check which branch
  is checked out before you run it.
- **One place per service**: stop it in the IDE before `apps.sh up` (the script checks the ports), and stop the container before you
  start it in the IDE.
- The repos are expected next to this one; otherwise set `OMS_REPOS=/path/to/the/folder`. If the infrastructure runs in another
  Docker network than `docker_default`, set `OMS_INFRA_NETWORK`.
- After a code change run `./apps.sh up` again: only what changed is rebuilt. An import that is running is cut off.
- **LocalStack keeps nothing after a restart**: without `terraform apply` the bucket is missing and imports fail, although the service is healthy.

## How it fits together

- **The jar is built outside Docker**, so the GitHub token for oms-core never gets near an image, and the local `../oms-core` is used.
- **Addresses**: inside a container `localhost` is the container itself, so the compose file passes `postgres:5432` and `keycloak:8080`.
  The token issuer stays `http://localhost:8180/realms/oms`: it is only compared with the token, never called.
- **Import upload links** are opened by the browser and by the service, so they use a name that works for both:
  `localhost.localstack.cloud`. For the browser it is public DNS for 127.0.0.1, for the container an `extra_hosts` entry. Without
  internet, or behind a router that blocks such answers, add `127.0.0.1 localhost.localstack.cloud` to `/etc/hosts`.
- **Excel imports**: two at once with this memory limit; one more waits up to 40 s, then gets a 503.
- **Memory**: the infrastructure uses about 4.5 GB. Raise Docker Desktop's limit to about 10 GB before all services run here.
