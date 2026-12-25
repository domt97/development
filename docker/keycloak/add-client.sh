#!/usr/bin/env bash
# Adds one client of realm-oms.json to a Keycloak whose realm exists already. The realm file is imported only once, so a
# client added to it later does not reach an existing realm; this keeps its users, passwords and signing keys, which a
# volume reset loses (docs/local-data.md, *Keycloak*). Never prints a secret. Do not run it with `set -x`.
#
# Usage (from docker/, Keycloak running): ./keycloak/add-client.sh <clientId>
# A client that exists is left as it is; when its secret is not the one of the secrets files the script says so and exits
# 1 (a changed secret needs a volume reset). KC_CONTAINER names another Keycloak container (a throwaway one).
set -euo pipefail

client=${1:?usage: add-client.sh <clientId>}
here=$(cd "$(dirname "$0")" && pwd)
kc=${KC_CONTAINER:-keycloak}
# The address comes from the container, so the client is created and checked in the same Keycloak.
port=$(docker port "$kc" 8080/tcp 2>/dev/null | sed -n 's/^127\.0\.0\.1:\([0-9]*\)$/\1/p' | head -1) || port=
if [[ -z "$port" ]]; then echo "add-client: container $kc is not running on 127.0.0.1" >&2; exit 1; fi
kc_url=http://localhost:$port

# The same layering as docker-compose.yml: the example first, then the git-ignored override.
set -a
. "$here/secrets/keycloak.env.example"
if [[ -f "$here/secrets/keycloak.env" ]]; then . "$here/secrets/keycloak.env"; fi
set +a

tmp=$(mktemp -d)
chmod 700 "$tmp"
cleanup() { docker exec "$kc" rm -f /tmp/add-client.kcadm >/dev/null 2>&1 || true; rm -rf "$tmp"; }
trap cleanup EXIT

# The client as the import would create it: only service clients, whose ${NAME} is replaced from the secrets files.
python3 - "$here/realm-oms.json" "$client" > "$tmp/client.json" <<'PY'
import json, os, re, sys
path, client_id = sys.argv[1:]
found = [c for c in json.load(open(path)).get("clients", []) if c["clientId"] == client_id]
if not found:
    sys.exit("add-client: no client %s in realm-oms.json" % client_id)
client = found[0]
# Anything beyond client credentials (a sign-in flow, another scope, a permission) needs more than this one object.
if (not client.get("serviceAccountsEnabled") or client.get("defaultClientScopes") != ["basic"]
        or client.get("optionalClientScopes")
        or any(client.get(f) is not False for f in ("publicClient", "standardFlowEnabled", "implicitFlowEnabled",
                                                    "directAccessGrantsEnabled", "fullScopeAllowed"))):
    sys.exit("add-client: %s is more than a client-credentials client: reset the volume instead" % client_id)
name = re.fullmatch(r"\$\{(\w+)\}", client.get("secret", ""))
if not name or not os.environ.get(name.group(1)):
    sys.exit("add-client: the secret of %s is not set (docker/keycloak/secrets/keycloak.env*)" % client_id)
client["secret"] = os.environ[name.group(1)]
print(json.dumps(client))
PY

# kcadm as the bootstrap admin inside the container: the password is expanded there, never on the host's command line.
kcadm() { docker exec -i "$kc" /opt/keycloak/bin/kcadm.sh "$@" --config /tmp/add-client.kcadm; }
if ! docker exec "$kc" bash -c '/opt/keycloak/bin/kcadm.sh config credentials --config /tmp/add-client.kcadm --server http://localhost:8080 --realm master --user "$KC_BOOTSTRAP_ADMIN_USERNAME" --password "$KC_BOOTSTRAP_ADMIN_PASSWORD" >/dev/null 2>&1'; then
  echo "add-client: cannot sign in to $kc as the bootstrap admin (healthy yet? admin password changed after the first start?)" >&2; exit 1
fi
found=$(kcadm get clients -r oms -q "clientId=$client" --fields clientId) \
  || { echo "add-client: cannot read the clients of realm oms, nothing changed" >&2; exit 1; }
if printf '%s' "$found" | grep -q '"clientId"'; then
  echo "add-client: $client exists already, nothing changed"
else
  kcadm create clients -r oms -f - < "$tmp/client.json" >/dev/null 2>"$tmp/err" \
    || { echo "add-client: Keycloak refused $client, nothing changed: $(head -1 "$tmp/err")" >&2; exit 1; }
  echo "add-client: $client created"
fi

# It works only when the secret of the secrets files gets a token.
python3 -c 'import json,sys; sys.stdout.write(json.load(open(sys.argv[1]))["secret"])' "$tmp/client.json" > "$tmp/secret"
status=$(curl -sS --max-time 10 -o /dev/null -w '%{http_code}' "$kc_url/realms/oms/protocol/openid-connect/token" \
  -d grant_type=client_credentials -d "client_id=$client" --data-urlencode "client_secret@$tmp/secret") || status=000
case "$status" in
  200) ;;
  400|401) echo "add-client: $client exists, but gets no token: another secret than the secrets files (needs a volume reset, docs/local-data.md), or changed by hand" >&2; exit 1 ;;
  *) echo "add-client: $client exists, but the check for a token failed (HTTP $status): run this again" >&2; exit 1 ;;
esac
echo "add-client: $client gets a token"
