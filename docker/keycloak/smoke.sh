#!/usr/bin/env bash
# Smoke checks for the local identity provider and the MerchantMemberChanged topic (ADR 0008 in oms-workspace).
# Prints decoded claims and PASS/FAIL only, never a token or a secret. Do not run it with `set -x`.
#
# Usage (from docker/, the stack running and ./kafka/create-topics.sh applied): ./keycloak/smoke.sh
# Exit code 1 when a check fails. The checks that change state (restart, volume reset, a blanked value, a topic
# altered by hand) are manual steps: docs/local-data.md, *Keycloak*.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
realm=http://localhost:8180/realms/oms
oidc=$realm/protocol/openid-connect
set -a
. "$here/secrets/keycloak.env.example"
if [[ -f "$here/secrets/keycloak.env" ]]; then . "$here/secrets/keycloak.env"; fi
set +a

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
chmod 700 "$tmp"
# Secrets reach curl through files, never on its command line (visible in ps).
secret_file() { printf '%s' "$2" > "$tmp/$1"; printf '%s' "$tmp/$1"; }

failed=0
pass() { echo "PASS $1"; }
fail() { echo "FAIL $1" >&2; failed=1; }
check() { local name=$1; shift; if "$@"; then pass "$name"; else fail "$name"; fi; }
c() { curl -sS --max-time 10 "$@"; }

# claims <jwt> <python expression over d>: true when the expression holds for the decoded payload. The token goes
# through the environment, not argv.
claims() {
  JWT=$1 python3 -c '
import base64, json, os, sys
parts = os.environ["JWT"].split(".")
if len(parts) != 3:
    print("     no token", file=sys.stderr); sys.exit(1)
p = parts[1]; p += "=" * (-len(p) % 4)
d = json.loads(base64.urlsafe_b64decode(p))
roles = (d.get("realm_access") or {}).get("roles", [])
ok = eval(sys.argv[1], {"d": d, "roles": roles})
print("     aud=%s azp=%s sub=%s roles=%s ttl=%s email=%s" % (d.get("aud"), d.get("azp"), d.get("sub"), roles,
      d["exp"] - d["iat"], "email" in d), file=sys.stderr)
sys.exit(0 if ok else 1)' "$2"
}
service_token() { # <client> <secret>; prints the token, or nothing
  c "$oidc/token" -d grant_type=client_credentials -d "client_id=$1" --data-urlencode "client_secret@$(secret_file cs "$2")" \
    | python3 -c 'import json,sys; b=json.load(sys.stdin); print(b.get("access_token","")); sys.exit(0 if "refresh_token" not in b else 3)'
}
token_error() { # <form args...>; prints the "error" field of a token request
  c "$oidc/token" "$@" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("error",""))'
}
authorize_status() { # <query args...>; prints the HTTP status of the authorize request (no redirects followed)
  c -o /dev/null -w '%{http_code}' -G "$oidc/auth" --data-urlencode response_type=code --data-urlencode scope=openid "$@"
}
authorize_location() { # <query args...>; prints the Location of the authorize response
  c -o /dev/null -D - -G "$oidc/auth" --data-urlencode response_type=code --data-urlencode scope=openid "$@" \
    | tr -d '\r' | sed -n 's/^[Ll]ocation: //p'
}

# S1 discovery and signing key
iss=$(c "$realm/.well-known/openid-configuration" | python3 -c 'import json,sys; print(json.load(sys.stdin)["issuer"])')
check "S1 issuer is http://localhost:8180/realms/oms" test "$iss" = "$realm"
check "S1 JWKS has an RS256 signing key" bash -c "curl -sS --max-time 10 '$oidc/certs' | python3 -c 'import json,sys; sys.exit(0 if any(k.get(\"alg\")==\"RS256\" and k.get(\"use\")==\"sig\" for k in json.load(sys.stdin)[\"keys\"]) else 1)'"

# S2 health
check "S2 container healthy" test "$(docker inspect -f '{{.State.Health.Status}}' keycloak)" = healthy

# S3, S4 service clients: client credentials, oms-internal only, no roles, no refresh token
for pair in "order-service:$ORDER_SERVICE_CLIENT_SECRET" "ops:$OPS_CLIENT_SECRET"; do
  cid=${pair%%:*}
  if t=$(service_token "$cid" "${pair#*:}") && [[ -n "$t" ]]; then
    check "S3/S4 $cid token: aud oms-internal only, no realm_access, 300 s" \
      claims "$t" "d['aud'] == 'oms-internal' and d['azp'] == '$cid' and 'realm_access' not in d and d['exp'] - d['iat'] == 300 and bool(d.get('sub'))"
  else
    fail "S3/S4 $cid token (none, or a refresh token was issued)"
  fi
done

# S5, S6 user tokens through the real sign-in
t=$("$here/get-token.sh" oms-admin platform.admin) || t=
check "S5 oms-admin/platform.admin: aud oms-api only, platform-admin, fixed sub" \
  claims "$t" "d['aud'] == 'oms-api' and d['azp'] == 'oms-admin' and 'platform-admin' in roles and d['sub'] == '00000000-0000-4000-a000-000000000001' and d['exp'] - d['iat'] == 300"
t=$("$here/get-token.sh" oms-admin owner) || t=
check "S6 oms-admin/owner: no platform-admin" claims "$t" "d['aud'] == 'oms-api' and 'platform-admin' not in roles"
for u in platform.admin owner; do
  t=$("$here/get-token.sh" oms-gateway "$u") || t=
  check "S6 oms-gateway/$u: aud oms-api only, no realm_access, no email" \
    claims "$t" "d['aud'] == 'oms-api' and d['azp'] == 'oms-gateway' and 'realm_access' not in d and 'email' not in d"
done

# S7 grants that must be refused
check "S7 oms-gateway client credentials refused" test "$(token_error -d grant_type=client_credentials -d client_id=oms-gateway --data-urlencode "client_secret@$(secret_file gw "$OMS_GATEWAY_CLIENT_SECRET")")" = unauthorized_client
check "S7 oms-admin client credentials refused" test "$(token_error -d grant_type=client_credentials -d client_id=oms-admin)" = unauthorized_client
check "S7 oms-admin password grant refused" test "$(token_error -d grant_type=password -d client_id=oms-admin -d username=owner --data-urlencode "password@$(secret_file pw "$OMS_LOCAL_USER_PASSWORD")")" = unauthorized_client
check "S7 ops with a wrong secret refused" test "$(token_error -d grant_type=client_credentials -d client_id=ops -d client_secret=wrong)" = unauthorized_client

# S8 redirect and PKCE rules
s=$(openssl rand 32 | openssl base64 -A | tr '+/' '-_' | tr -d '=')
check "S8 oms-gateway registered redirect: login page" test "$(authorize_status --data-urlencode client_id=oms-gateway --data-urlencode redirect_uri=http://localhost:5173/auth/login/oauth2/code/oms)" = 200
check "S8 oms-gateway other path refused" test "$(authorize_status --data-urlencode client_id=oms-gateway --data-urlencode redirect_uri=http://localhost:5173/auth/other)" = 400
for bad in http://localhost:8199/other "http://localhost:@evil.example/cb" http://evil.example/cb http://localhost:8200/cb; do
  check "S8 oms-admin redirect $bad refused" test "$(authorize_status --data-urlencode client_id=oms-admin --data-urlencode "redirect_uri=$bad" --data-urlencode code_challenge=$s --data-urlencode code_challenge_method=S256)" = 400
done
check "S8 oms-admin with PKCE S256: login page" test "$(authorize_status --data-urlencode client_id=oms-admin --data-urlencode redirect_uri=http://localhost:8199/cb --data-urlencode code_challenge=$s --data-urlencode code_challenge_method=S256)" = 200
for args in "" "code_challenge_method=plain"; do
  loc=$(authorize_location --data-urlencode client_id=oms-admin --data-urlencode redirect_uri=http://localhost:8199/cb \
    ${args:+--data-urlencode code_challenge=$s --data-urlencode $args})
  check "S8 oms-admin PKCE ${args:-missing} refused with an error redirect" bash -c "[[ '$loc' == http://localhost:8199/cb\\?*error=* ]]"
done

# S10 the compacted topic
cfg=$(docker exec -e JMX_PORT= -e KAFKA_JMX_OPTS= kafka kafka-configs --bootstrap-server kafka:29092 --describe \
  --entity-type topics --entity-name MerchantMemberChanged 2>/dev/null || true)
for want in cleanup.policy=compact segment.ms=600000 min.cleanable.dirty.ratio=0.1; do
  check "S10 MerchantMemberChanged $want" bash -c "printf '%s\n' \"\$1\" | awk -v w='$want' 'index(\$1, w) == 1 && length(\$1) == length(w) { f = 1 } END { exit !f }'" _ "$cfg"
done
parts=$(docker exec -e JMX_PORT= -e KAFKA_JMX_OPTS= kafka kafka-topics --bootstrap-server kafka:29092 --describe \
  --topic MerchantMemberChanged 2>/dev/null | sed -n 's/.*PartitionCount: *\([0-9]*\).*/\1/p' | head -1 || true)
check "S10 MerchantMemberChanged 6 partitions" test "${parts:-0}" = 6

# S14 bootstrap admin (master realm). The password is expanded inside the container only.
check "S14 bootstrap admin signs in" docker exec keycloak bash -c \
  '/opt/keycloak/bin/kcadm.sh config credentials --config /tmp/kcadm.config --server http://localhost:8080 --realm master --user "$KC_BOOTSTRAP_ADMIN_USERNAME" --password "$KC_BOOTSTRAP_ADMIN_PASSWORD" >/dev/null 2>&1; rc=$?; rm -f /tmp/kcadm.config; exit $rc'

exit "$failed"
