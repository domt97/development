#!/usr/bin/env bash
# Smoke checks for the local identity provider (ADR 0008, ADR 0009 in oms-workspace) and the MerchantMemberChanged
# topic. Prints decoded claims and PASS/FAIL/INFO/SKIP only, never a token, a secret or a password. Do not run it with
# `set -x`.
#
# Usage (from docker/, the stack running and ./kafka/create-topics.sh applied): ./keycloak/smoke.sh
# Exit code 1 when a check fails. It creates throwaway users (smoke-<random>) and deletes them by id on exit. The
# checks that change state (restart, volume reset, a blanked value, a topic altered by hand) are manual steps:
# docs/local-data.md, *Keycloak*. KC_URL and KC_CONTAINER point it at another Keycloak (a throwaway test container).
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
kc_url=${KC_URL:-http://localhost:8180}
kc=${KC_CONTAINER:-keycloak}
realm=$kc_url/realms/oms
admin=$kc_url/admin/realms/oms
started=$(date -u +%Y-%m-%dT%H:%M:%SZ)
oidc=$realm/protocol/openid-connect
set -a
. "$here/secrets/keycloak.env.example"
if [[ -f "$here/secrets/keycloak.env" ]]; then . "$here/secrets/keycloak.env"; fi
set +a

tmp=$(mktemp -d)
chmod 700 "$tmp"
created=()   # user ids (from Location) to delete on exit
cleanup() {
  set +e
  if [[ -f "$tmp/created" ]]; then while IFS= read -r id; do created+=("$id"); done < "$tmp/created"; fi
  if ((${#created[@]})); then
    local t; t=$(service_token oms-auth-admin "$OMS_AUTH_ADMIN_CLIENT_SECRET" 2>/dev/null)
    printf 'Authorization: Bearer %s' "$t" > "$tmp/ah"
    for id in "${created[@]}"; do curl -sS --max-time 10 -o /dev/null -X DELETE -H @"$tmp/ah" "$admin/users/$id"; done
  fi
  docker exec "$kc" rm -f /tmp/smoke.kcadm >/dev/null 2>&1
  rm -rf "$tmp"
}
trap cleanup EXIT
# Secrets reach curl through files, never on its command line (visible in ps).
secret_file() { printf '%s' "$2" > "$tmp/$1"; printf '%s' "$tmp/$1"; }

failed=0
pass() { echo "PASS $1"; }
fail() { echo "FAIL $1" >&2; failed=1; }
check() { local name=$1; shift; if "$@"; then pass "$name"; else fail "$name"; fi; }
info() { echo "INFO $1"; }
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
absent = ("email", "name", "given_name", "family_name", "preferred_username", "email_verified", "realm_access",
          "resource_access")
ok = eval(sys.argv[1], {"d": d, "roles": roles, "absent": absent})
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
password_grant() { # <client> <secret-or-empty> <user> <password>; prints the token response body
  local args=(-d grant_type=password -d "client_id=$1" --data-urlencode "username=$3"
              --data-urlencode "password@$(secret_file pw "$4")")
  if [[ -n "$2" ]]; then args+=(--data-urlencode "client_secret@$(secret_file cs "$2")"); fi
  c "$oidc/token" "${args[@]}"
}
# refresh_typ <jwt>: true when the token is an ordinary (not offline) refresh token. A shell function with a prefix
# assignment: the token goes into python's environment, never into any process's argv.
refresh_typ() {
  JWT=$1 python3 -c 'import base64,json,os; p=os.environ["JWT"].split(".")[1]; p+="="*(-len(p)%4); d=json.loads(base64.urlsafe_b64decode(p)); raise SystemExit(0 if d.get("typ")=="Refresh" else 1)'
}
field() { python3 -c 'import json,sys; print(json.load(sys.stdin).get(sys.argv[1],""))' "$1"; }
# Admin API as oms-auth-admin: aapi <method> <path> [json-body]; prints the HTTP status; the body lands in $tmp/body,
# the headers in $tmp/hdr.
aapi() {
  local args=(-o "$tmp/body" -D "$tmp/hdr" -w '%{http_code}' -X "$1" -H @"$tmp/aah")
  if [[ $# -ge 3 ]]; then printf '%s' "$3" > "$tmp/req"; args+=(-H 'Content-Type: application/json' --data-binary @"$tmp/req"); fi
  local code; code=$(c "${args[@]}" "$admin$2")
  if [[ -n "${SMOKE_DEBUG:-}" ]]; then echo "     $1 ${2%%\?*} -> $code" >&2; fi
  printf '%s' "$code"
}
# The same with another client's token: tapi <token> <method> <path> [json-body]
tapi() {
  printf 'Authorization: Bearer %s' "$1" > "$tmp/th"
  local args=(-o /dev/null -w '%{http_code}' -X "$2" -H @"$tmp/th")
  if [[ $# -ge 4 ]]; then printf '%s' "$4" > "$tmp/req"; args+=(-H 'Content-Type: application/json' --data-binary @"$tmp/req"); fi
  c "${args[@]}" "$admin$3"
}
# status_is <status> <aapi args...>: the admin call answered that status (no "$(...)" around quoted JSON: bash 3.2)
status_is() { local want=$1; shift; [[ "$(aapi "$@")" == "$want" ]]; }
location_id() { tr -d '\r' < "$tmp/hdr" | sed -n 's#^[Ll]ocation: .*/users/##p' | head -1; }
# kcadm as the bootstrap admin inside the container: the password is expanded there, never on the host's command line.
kcadm() { docker exec -i "$kc" /opt/keycloak/bin/kcadm.sh "$@" --config /tmp/smoke.kcadm; }
kcadm_login() {
  docker exec "$kc" bash -c '/opt/keycloak/bin/kcadm.sh config credentials --config /tmp/smoke.kcadm --server http://localhost:8080 --realm master --user "$KC_BOOTSTRAP_ADMIN_USERNAME" --password "$KC_BOOTSTRAP_ADMIN_PASSWORD" >/dev/null 2>&1'
}
rnd() { openssl rand -hex 4; }
newpw() { local v; v=$(printf 'pw-%s-%s' "$(openssl rand -hex 6)" "$1"); printf '%s\n' "$v" >> "$tmp/pwlist"; printf '%s' "$v"; }
# A throwaway staff user created by oms-auth-admin (as auth-service's sign-up): mkuser <handle> <password>; prints the id.
mkuser() {
  local st
  st=$(aapi POST /users "{\"username\":\"$1\",\"enabled\":true,\"groups\":[\"/staff\"],\"credentials\":[{\"type\":\"password\",\"value\":\"$2\",\"temporary\":false}]}")
  [[ "$st" == 201 ]] || return 1
  local id; id=$(location_id); [[ -n "$id" ]] || return 1
  echo "$id" >> "$tmp/created"; printf '%s' "$id"
}
# userid_by_name <handle>: prints the id, or nothing; fails when the lookup itself fails
userid_by_name() { local out; out=$(kcadm get users -r oms -q "username=$1" -q exact=true --fields id 2>/dev/null) || return 1
  printf '%s' "$out" | python3 -c 'import json,sys; u=json.load(sys.stdin); print(u[0]["id"] if u else "")'; }

authorize_location() { # <query args...>; prints the Location of the authorize response
  c -o /dev/null -D - -G "$oidc/auth" --data-urlencode response_type=code --data-urlencode scope=openid "$@" \
    | tr -d '\r' | sed -n 's/^[Ll]ocation: //p'
}

# S1 discovery and signing key
iss=$(c "$realm/.well-known/openid-configuration" | python3 -c 'import json,sys; print(json.load(sys.stdin)["issuer"])')
check "S1 issuer is http://localhost:8180/realms/oms" test "$iss" = "$realm"
check "S1 JWKS has an RS256 signing key" bash -c "curl -sS --max-time 10 '$oidc/certs' | python3 -c 'import json,sys; sys.exit(0 if any(k.get(\"alg\")==\"RS256\" and k.get(\"use\")==\"sig\" for k in json.load(sys.stdin)[\"keys\"]) else 1)'"

# S2 health
check "S2 container healthy" test "$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$kc")" = healthy

# S3, S4 service clients: client credentials, one audience, no roles, no refresh token
for spec in "order-service:oms-internal:$ORDER_SERVICE_CLIENT_SECRET" "ops:oms-internal:$OPS_CLIENT_SECRET" \
            "cart-service:oms-internal:$CART_SERVICE_CLIENT_SECRET" \
            "oms-gateway:oms-auth-internal:$OMS_GATEWAY_CLIENT_SECRET"; do
  cid=${spec%%:*}; rest=${spec#*:}; aud=${rest%%:*}
  if t=$(service_token "$cid" "${rest#*:}") && [[ -n "$t" ]]; then
    check "S3/S4 $cid token: aud $aud only, no realm_access or resource_access, 300 s" \
      claims "$t" "d['aud'] == '$aud' and d['azp'] == '$cid' and 'realm_access' not in d and 'resource_access' not in d and d['exp'] - d['iat'] == 300 and bool(d.get('sub'))"
  else
    fail "S3/S4 $cid token (none, or a refresh token was issued)"
  fi
done
gw_token=$(service_token oms-gateway "$OMS_GATEWAY_CLIENT_SECRET") || gw_token=
os_token=$(service_token order-service "$ORDER_SERVICE_CLIENT_SECRET") || os_token=
cs_token=$(service_token cart-service "$CART_SERVICE_CLIENT_SECRET") || cs_token=

# S5 platform admins through Keycloak's own page (oms-admin, PKCE)
t=$("$here/get-token.sh" oms-admin platform.admin) || t=
check "S5 oms-admin/platform.admin: aud oms-api only, platform-admin, fixed sub" \
  claims "$t" "d['aud'] == 'oms-api' and d['azp'] == 'oms-admin' and 'platform-admin' in roles and d['sub'] == '00000000-0000-4000-a000-000000000001' and d['exp'] - d['iat'] == 300"
t=$("$here/get-token.sh" oms-admin owner) || t=
check "S5 oms-admin/owner: no platform-admin" claims "$t" "d['aud'] == 'oms-api' and 'platform-admin' not in roles"

# S6 staff tokens through the password grant on oms-auth (ADR 0009): sub only, no profile claims
for pair in owner:00000000-0000-4000-a000-000000000002 platform.admin:00000000-0000-4000-a000-000000000001; do
  u=${pair%%:*}
  t=$("$here/get-token.sh" oms-auth "$u") || t=
  check "S6 oms-auth/$u: aud oms-api, azp oms-auth, fixed sub, no name/email/roles claims" \
    claims "$t" "d['aud'] == 'oms-api' and d['azp'] == 'oms-auth' and d['sub'] == '${pair#*:}' and not any(k in d for k in absent) and d['exp'] - d['iat'] == 300"
done
for sc in "profile email" offline_access; do
  body=$(c "$oidc/token" -d grant_type=password -d client_id=oms-auth --data-urlencode "client_secret@$(secret_file cs "$OMS_AUTH_CLIENT_SECRET")" \
    -d username=owner --data-urlencode "password@$(secret_file pw "$OMS_LOCAL_USER_PASSWORD")" --data-urlencode "scope=$sc")
  at=$(printf '%s' "$body" | field access_token); rt=$(printf '%s' "$body" | field refresh_token)
  if [[ -z "$at" ]]; then
    err=$(printf '%s' "$body" | field error)
    check "S6 oms-auth asking scope '$sc': refused as an invalid scope ($err)" bash -c '[[ "$1" == invalid_scope || "$1" == invalid_request ]]' _ "$err"
  else
    # the refresh token's type is read through the environment, never argv (ps)
    check "S6 oms-auth asking scope '$sc': not an offline token" refresh_typ "$rt"
    check "S6 '$sc' access token without profile claims" claims "$at" "not any(k in d for k in absent)"
  fi
done

# S7 grants that must be refused
check "S7 oms-auth client credentials refused" test "$(token_error -d grant_type=client_credentials -d client_id=oms-auth --data-urlencode "client_secret@$(secret_file cs "$OMS_AUTH_CLIENT_SECRET")")" = unauthorized_client
check "S7 oms-auth-admin password grant refused" test "$(password_grant oms-auth-admin "$OMS_AUTH_ADMIN_CLIENT_SECRET" owner "$OMS_LOCAL_USER_PASSWORD" | field error)" = unauthorized_client
check "S7 oms-gateway password grant refused" test "$(password_grant oms-gateway "$OMS_GATEWAY_CLIENT_SECRET" owner "$OMS_LOCAL_USER_PASSWORD" | field error)" = unauthorized_client
check "S7 oms-auth with a wrong secret refused" test "$(password_grant oms-auth wrong-secret owner "$OMS_LOCAL_USER_PASSWORD" | field error)" = unauthorized_client
check "S7 admin-cli password grant in realm oms refused" test "$(password_grant admin-cli "" owner "$OMS_LOCAL_USER_PASSWORD" | field error)" = unauthorized_client
check "S7 oms-admin client credentials refused" test "$(token_error -d grant_type=client_credentials -d client_id=oms-admin)" = unauthorized_client
check "S7 oms-admin password grant refused" test "$(password_grant oms-admin "" owner "$OMS_LOCAL_USER_PASSWORD" | field error)" = unauthorized_client
check "S7 ops with a wrong secret refused" test "$(token_error -d grant_type=client_credentials -d client_id=ops -d client_secret=wrong)" = unauthorized_client

# S8 no Keycloak sign-in page for staff (BR-USR-08); oms-admin redirect and PKCE rules
s=$(openssl rand 32 | openssl base64 -A | tr '+/' '-_' | tr -d '=')
# Each client with the redirect it would accept if enabled, so a 400 means "no sign-in here", not a bad redirect.
for pair in "oms-auth:http://localhost:5173/x" "oms-auth-admin:http://localhost:5173/x" "oms-gateway:http://localhost:5173/x" \
            "account-console:$kc_url/realms/oms/account/" "account:$kc_url/realms/oms/account/" \
            "security-admin-console:$kc_url/admin/oms/console/"; do
  cid=${pair%%:*}
  st=$(authorize_status --data-urlencode client_id=$cid --data-urlencode "redirect_uri=${pair#*:}")
  check "S8 no Keycloak sign-in page for $cid (status $st)" test "$st" = 400
done
for bad in http://localhost:8199/other "http://localhost:@evil.example/cb" http://evil.example/cb http://localhost:8200/cb; do
  check "S8 oms-admin redirect $bad refused" test "$(authorize_status --data-urlencode client_id=oms-admin --data-urlencode "redirect_uri=$bad" --data-urlencode code_challenge=$s --data-urlencode code_challenge_method=S256)" = 400
done
check "S8 oms-admin with PKCE S256: login page" test "$(authorize_status --data-urlencode client_id=oms-admin --data-urlencode redirect_uri=http://localhost:8199/cb --data-urlencode code_challenge=$s --data-urlencode code_challenge_method=S256)" = 200
for args in "" "code_challenge_method=plain"; do
  loc=$(authorize_location --data-urlencode client_id=oms-admin --data-urlencode redirect_uri=http://localhost:8199/cb \
    ${args:+--data-urlencode code_challenge=$s --data-urlencode $args})
  check "S8 oms-admin PKCE ${args:-missing} refused with an error redirect" bash -c "[[ '$loc' == http://localhost:8199/cb\\?*error=* ]]"
done

# --- ADR 0009 account checks. oms-auth-admin token for the admin API; the bootstrap admin through kcadm. ---
aa_token=$(service_token oms-auth-admin "$OMS_AUTH_ADMIN_CLIENT_SECRET") || aa_token=
printf 'Authorization: Bearer %s' "$aa_token" > "$tmp/aah"
check "A0 oms-auth-admin token: aud is the admin API, no realm roles" claims "$aa_token" "d['azp'] == 'oms-auth-admin' and 'realm_access' not in d and str(d.get('aud','')).endswith('/admin/realms/oms')"
kcadm_login || fail "A0 kcadm login as the bootstrap admin"
pa=00000000-0000-4000-a000-000000000001
staff_gid=00000000-0000-4000-b000-000000000001

# A9 what auth-service needs, all allowed on a staff member
h=smoke-$(rnd); p0=$(newpw a9)
if uid=$(mkuser "$h" "$p0"); then
  pass "A9 create a user into /staff"
  check "A9 read it" status_is 200 GET "/users/$uid"
  check "A9 read its composite realm roles" status_is 200 GET "/users/$uid/role-mappings/realm/composite"
  t=$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p0" | field access_token)
  check "A5 an admin-created user (handle and password only) signs in; sub = the created id" claims "$t" "d['sub'] == '$uid'"
  check "A9 reset its password" status_is 204 PUT "/users/$uid/reset-password" "{\"type\":\"password\",\"value\":\"$(newpw r)\",\"temporary\":false}"
  check "A9 sign out its sessions" status_is 204 POST "/users/$uid/logout"
  # A10 what auth-service must not do
  role=$(kcadm get roles/platform-admin -r oms --fields id,name 2>/dev/null | tr -d '\n ')
  check "A10 map platform-admin onto a staff member refused" status_is 403 POST "/users/$uid/role-mappings/realm" "[$role]"
  check "A10 impersonate a staff member refused" status_is 403 POST "/users/$uid/impersonation"
  check "A9 delete it by id" status_is 204 DELETE "/users/$uid"
else
  fail "A9 create a user into /staff"
fi
check "A10 create without a group refused" status_is 403 POST /users "{\"username\":\"smoke-$(rnd)\",\"enabled\":true}"
check "A10 read platform.admin refused" status_is 403 GET "/users/$pa"
check "A10 reset platform.admin's password refused" status_is 403 PUT "/users/$pa/reset-password" '{"type":"password","value":"never-applied-pw-1","temporary":false}'
check "A10 put platform.admin into staff refused" status_is 403 PUT "/users/$pa/groups/$staff_gid"
gw_sa=$(kcadm get clients -r oms -q clientId=oms-gateway --fields id 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["id"])')
gw_sa_user=$(kcadm get "clients/$gw_sa/service-account-user" -r oms --fields id 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
check "A10 read a service-account user refused" status_is 403 GET "/users/$gw_sa_user"
check "A10 put a service-account user into staff refused" status_is 403 PUT "/users/$gw_sa_user/groups/$staff_gid"
members=$(kcadm get "groups/$staff_gid/members" -r oms --fields username 2>/dev/null | python3 -c 'import json,sys; print(",".join(sorted(u["username"] for u in json.load(sys.stdin))))')
check "A10 no service-account user is in the staff group" python3 -c 'import sys; sys.exit(1 if any(m.startswith("service-account-") for m in sys.argv[1].split(",")) else 0)' "$members"
check "A10 owner, manager and staff are in the staff group" python3 -c 'import sys; sys.exit(0 if {"owner","manager","staff"} <= set(sys.argv[1].split(",")) else 1)' "$members"
h=smoke-$(rnd)
st=$(aapi POST /users "{\"username\":\"$h\",\"enabled\":true,\"groups\":[\"/staff\"],\"realmRoles\":[\"platform-admin\"],\"clientRoles\":{\"realm-management\":[\"manage-users\"]},\"credentials\":[{\"type\":\"password\",\"value\":\"$(newpw rr)\",\"temporary\":false}]}")
if [[ "$st" == 201 ]]; then
  rid=$(location_id); created+=("$rid")
  aapi GET "/users/$rid/role-mappings/realm/composite" >/dev/null
  check "A10 roles in a create body are not given" bash -c '! grep -q platform-admin "$1"' _ "$tmp/body"
  cm=$(kcadm get "users/$rid/role-mappings/clients/$(kcadm get clients -r oms -q clientId=realm-management --fields id 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["id"])')" -r oms 2>/dev/null | tr -d '\n ')
  check "A10 client roles in a create body are not given" test "$cm" = "[]"
else
  pass "A10 roles in a create body refused (status $st)"
fi
check "A10 list clients refused" status_is 403 GET "/clients?max=1"
check "A10 update the realm refused" status_is 403 PUT "" '{"bruteForceProtected":false}'
for pair in "oms-gateway:$gw_token" "order-service:$os_token" "cart-service:$cs_token"; do
  t=${pair#*:}
  check "N1 ${pair%%:*} reads platform.admin: refused" bash -c '[[ "$1" == 401 || "$1" == 403 ]]' _ "$(tapi "$t" GET "/users/$pa")"
  check "N1 ${pair%%:*} resets platform.admin's password: refused" bash -c '[[ "$1" == 401 || "$1" == 403 ]]' _ "$(tapi "$t" PUT "/users/$pa/reset-password" '{"type":"password","value":"never-applied-pw-1","temporary":false}')"
done

# A6 a refused password on create leaves no user; A8 handles outside the rule are refused
h=smoke-$(rnd)
check "A6 create with an 8-character password refused" status_is 400 POST /users "{\"username\":\"$h\",\"enabled\":true,\"groups\":[\"/staff\"],\"credentials\":[{\"type\":\"password\",\"value\":\"short-pw\",\"temporary\":false}]}"
if left=$(userid_by_name "$h"); then check "A6 no user left after the refused create" test -z "$left"; else fail "A6 lookup of the refused handle"; fi
for bad in "Bad Handle!" "service-account-x$(rnd)" "ab"; do
  st=$(aapi POST /users "{\"username\":\"$bad\",\"enabled\":true,\"groups\":[\"/staff\"],\"credentials\":[{\"type\":\"password\",\"value\":\"$(newpw a8)\",\"temporary\":false}]}")
  check "A8 handle '$bad' refused (status $st)" test "$st" = 400
done
h=SMOKE-$(rnd)
st=$(aapi POST /users "{\"username\":\"$h\",\"enabled\":true,\"groups\":[\"/staff\"],\"credentials\":[{\"type\":\"password\",\"value\":\"$(newpw up)\",\"temporary\":false}]}")
if [[ "$st" == 201 ]]; then created+=("$(location_id)"); fi
info "A8 upper-case handle $h: status $st (201 = stored in lower case, 400 = refused); auth-service lower-cases first"
st=$(aapi POST /users "{\"username\":\"platform.admin\",\"enabled\":true,\"groups\":[\"/staff\"],\"credentials\":[{\"type\":\"password\",\"value\":\"$(newpw pa)\",\"temporary\":false}]}")
info "A8 sign-up with platform.admin's handle: status $st (auth-service maps 409 and 403 to HANDLE_TAKEN)"
check "A8 platform.admin's handle not created into staff" bash -c '[[ "$1" == 409 || "$1" == 403 ]]' _ "$st"

# A7 password rule on reset (BR-USR-09)
h=smoke-$(rnd); q0=$(newpw h0); q1=$(newpw h1); q2=$(newpw h2); q3=$(newpw h3)
if uid=$(mkuser "$h" "$q0"); then
  for q in "$q1" "$q2" "$q3"; do aapi PUT "/users/$uid/reset-password" "{\"type\":\"password\",\"value\":\"$q\",\"temporary\":false}" >/dev/null; done
  check "A7 a password 3 changes back is allowed again (history 3 includes the current)" status_is 204 PUT "/users/$uid/reset-password" "{\"type\":\"password\",\"value\":\"$q0\",\"temporary\":false}"
  check "A7 the current password again refused" status_is 400 PUT "/users/$uid/reset-password" "{\"type\":\"password\",\"value\":\"$q0\",\"temporary\":false}"
  check "A7 129 characters refused" status_is 400 PUT "/users/$uid/reset-password" "{\"type\":\"password\",\"value\":\"$(printf 'x%.0s' {1..129})\",\"temporary\":false}"
  check "A7 11 characters refused" status_is 400 PUT "/users/$uid/reset-password" '{"type":"password","value":"elevenchars","temporary":false}'
  check "A7 the handle as password refused" status_is 400 PUT "/users/$uid/reset-password" "{\"type\":\"password\",\"value\":\"$h\",\"temporary\":false}"
  up=$(printf '%s' "$h" | tr a-z A-Z); body="{\"type\":\"password\",\"value\":\"$up\",\"temporary\":false}"
  st=$(aapi PUT "/users/$uid/reset-password" "$body"); info "A7 the handle in upper case as password: status $st"
else
  fail "A7 create"
fi

# A1, A2, A4 and a user without a credential
h=smoke-$(rnd); p=$(newpw a1)
if uid=$(mkuser "$h" "$p"); then
  body=$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p"); rt=$(printf '%s' "$body" | field refresh_token)
  check "A4 sign in" test -n "$rt"
  printf '%s' "$rt" > "$tmp/rt"
  st=$(c -o /dev/null -w '%{http_code}' "$oidc/logout" -d client_id=oms-auth --data-urlencode "client_secret@$(secret_file cs "$OMS_AUTH_CLIENT_SECRET")" --data-urlencode "refresh_token@$tmp/rt")
  check "A4 /logout with the refresh token: 204" test "$st" = 204
  check "A4 the refresh token no longer works" test "$(token_error -d grant_type=refresh_token -d client_id=oms-auth --data-urlencode "client_secret@$(secret_file cs "$OMS_AUTH_CLIENT_SECRET")" --data-urlencode "refresh_token@$tmp/rt")" = invalid_grant
  check "A1 set a pending required action" status_is 204 PUT "/users/$uid" '{"requiredActions":["UPDATE_PASSWORD"]}'
  check "A1 a pending required action refuses the grant" test "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | field error)" = invalid_grant
  check "A2 clear the action, then sign-in works again" status_is 204 PUT "/users/$uid" '{"requiredActions":[]}'
  check "A2 control: the same user signs in" test -n "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | field access_token)"
  check "A2 disable the user" status_is 204 PUT "/users/$uid" '{"enabled":false}'
  aapi GET "/users/$uid" >/dev/null
  check "A2 the user reads back disabled with no pending action" python3 -c 'import json,sys; u=json.load(open(sys.argv[1])); sys.exit(0 if u["enabled"] is False and not u.get("requiredActions") else 1)' "$tmp/body"
  check "A2 a disabled user refused" test "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | field error)" = invalid_grant
else
  fail "A1/A2/A4 create"
fi
h=smoke-$(rnd)
if aapi POST /users "{\"username\":\"$h\",\"enabled\":true,\"groups\":[\"/staff\"]}" | grep -q 201; then
  created+=("$(location_id)")
  check "A5 a user without a credential refused" test "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$(newpw nc)" | field error)" = invalid_grant
fi

# K1 the list of common passwords (BR-USR-09, passwordBlacklist): refused on create and on reset; an unlisted one passes
listed=password1234; printf '%s\n%s\n' "$listed" "$(printf '%s' "$listed" | tr a-z A-Z)" >> "$tmp/pwlist"
blacklisted() { python3 -c 'import json,sys; sys.exit(0 if json.load(open(sys.argv[1])).get("error") == "invalidPasswordBlacklistedMessage" else 1)' "$tmp/body"; }
h=smoke-$(rnd)
check "K1 create with a listed password: 400" status_is 400 POST /users "{\"username\":\"$h\",\"enabled\":true,\"groups\":[\"/staff\"],\"credentials\":[{\"type\":\"password\",\"value\":\"$listed\",\"temporary\":false}]}"
check "K1 create refused with invalidPasswordBlacklistedMessage" blacklisted
if left=$(userid_by_name "$h"); then check "K1 no user left after the refused create" test -z "$left"; else fail "K1 look up the refused handle"; fi
h=smoke-$(rnd); p=$(newpw k1)
if uid=$(mkuser "$h" "$p"); then
  pass "K1 control: an unlisted password is accepted on create"
  check "K1 reset to a listed password: 400" status_is 400 PUT "/users/$uid/reset-password" "{\"type\":\"password\",\"value\":\"$listed\",\"temporary\":false}"
  check "K1 reset refused with invalidPasswordBlacklistedMessage" blacklisted
  check "K1 the old password still signs in" test -n "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | field access_token)"
  up=$(printf '%s' "$listed" | tr a-z A-Z)
  check "K1 reset to the listed password in upper case: 400" status_is 400 PUT "/users/$uid/reset-password" "{\"type\":\"password\",\"value\":\"$up\",\"temporary\":false}"
  check "K1 upper case refused with invalidPasswordBlacklistedMessage" blacklisted
else
  fail "K1 create with an unlisted password"
fi

# K2..K4 refresh-token rotation (revokeRefreshToken, refreshTokenMaxReuse 0; ADR 0009)
refresh() { # <file with the refresh token>; prints the token response body
  c "$oidc/token" -d grant_type=refresh_token -d client_id=oms-auth --data-urlencode "client_secret@$(secret_file cs "$OMS_AUTH_CLIENT_SECRET")" --data-urlencode "refresh_token@$1"
}
sessions_of() { # <user id>; prints the number of the user's sessions, or nothing when the read fails
  kcadm get "users/$1/sessions" -r oms 2>/dev/null | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))'
}
chain() { # <user> <password>: rt1 from a sign-in, rt2 from refreshing rt1, rt3 from refreshing rt2 (files in $tmp)
  local v
  v=$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$1" "$2" | field refresh_token); printf '%s' "$v" > "$tmp/rt1"
  v=$(refresh "$tmp/rt1" | field refresh_token); printf '%s' "$v" > "$tmp/rt2"
  v=$(refresh "$tmp/rt2" | field refresh_token); printf '%s' "$v" > "$tmp/rt3"
}
h=smoke-$(rnd); p=$(newpw k2)
if uid=$(mkuser "$h" "$p"); then
  chain "$h" "$p"
  check "K2 each refresh answers a new refresh token" bash -c '[[ -s "$1" && -s "$2" && -s "$3" ]] && ! cmp -s "$1" "$2" && ! cmp -s "$2" "$3"' _ "$tmp/rt1" "$tmp/rt2" "$tmp/rt3"
  check "K2 the rotated-out refresh token is refused (invalid_grant)" test "$(refresh "$tmp/rt1" | field error)" = invalid_grant
  check "K3 after that reuse the newest refresh token is refused too" test "$(refresh "$tmp/rt3" | field error)" = invalid_grant
  check "K3 the user session stays after the reuse (1 session)" test "$(sessions_of "$uid")" = 1
  # The gateway's clean-up after a refused refresh: /logout with the refused (reused) token ends that leftover session.
  st=$(c -o /dev/null -w '%{http_code}' "$oidc/logout" -d client_id=oms-auth --data-urlencode "client_secret@$(secret_file cs "$OMS_AUTH_CLIENT_SECRET")" --data-urlencode "refresh_token@$tmp/rt1")
  check "K3 /logout with the refused token after the chain died: 204" test "$st" = 204
  check "K3 the user has no session left after that /logout" test "$(sessions_of "$uid")" = 0
else
  fail "K2 create"
fi
# K3b a copy reused an old token: the holder of the newest (now refused) token signs the session out with it
h=smoke-$(rnd); p=$(newpw k3b)
if uid=$(mkuser "$h" "$p"); then
  chain "$h" "$p"
  check "K3b the reuse of a rotated-out token is refused" test "$(refresh "$tmp/rt1" | field error)" = invalid_grant
  check "K3b the newest refresh token is refused after it" test "$(refresh "$tmp/rt3" | field error)" = invalid_grant
  check "K3b control: the user session stays (1 session)" test "$(sessions_of "$uid")" = 1
  st=$(c -o /dev/null -w '%{http_code}' "$oidc/logout" -d client_id=oms-auth --data-urlencode "client_secret@$(secret_file cs "$OMS_AUTH_CLIENT_SECRET")" --data-urlencode "refresh_token@$tmp/rt3")
  check "K3b /logout with the newest (refused) token: 204" test "$st" = 204
  check "K3b the user has no session left" test "$(sessions_of "$uid")" = 0
else
  fail "K3b create"
fi
h=smoke-$(rnd); p=$(newpw k4)
if uid=$(mkuser "$h" "$p"); then
  chain "$h" "$p"
  check "K4 control: the user has a session" test "$(sessions_of "$uid")" = 1
  st=$(c -o /dev/null -w '%{http_code}' "$oidc/logout" -d client_id=oms-auth --data-urlencode "client_secret@$(secret_file cs "$OMS_AUTH_CLIENT_SECRET")" --data-urlencode "refresh_token@$tmp/rt1")
  check "K4 /logout with a rotated-out refresh token: 204" test "$st" = 204
  check "K4 the newest refresh token is refused after it" test "$(refresh "$tmp/rt3" | field error)" = invalid_grant
  check "K4 the user has no session left" test "$(sessions_of "$uid")" = 0
else
  fail "K4 create"
fi

# A3 a user with a one-time-code credential cannot sign in with the password alone (until codes exist, BR-USR-11)
h=totp-$(rnd); p=$(newpw a3)
printf '%s' "{\"ifResourceExists\":\"FAIL\",\"users\":[{\"username\":\"$h\",\"enabled\":true,\"groups\":[\"/staff\"],\"credentials\":[{\"type\":\"password\",\"value\":\"$p\",\"temporary\":false},{\"type\":\"otp\",\"userLabel\":\"smoke\",\"secretData\":\"{\\\"value\\\":\\\"JBSWY3DPEHPK3PXP\\\"}\",\"credentialData\":\"{\\\"subType\\\":\\\"totp\\\",\\\"digits\\\":6,\\\"counter\\\":0,\\\"period\\\":30,\\\"algorithm\\\":\\\"HmacSHA1\\\"}\"}]}]}" > "$tmp/pi"
if docker exec -i "$kc" /opt/keycloak/bin/kcadm.sh create partialImport -r oms -f - --config /tmp/smoke.kcadm < "$tmp/pi" >/dev/null 2>&1; then
  tid=$(userid_by_name "$h") || { fail "A3 look up the one-time-code user"; tid=; }
  if [[ -n "$tid" ]]; then created+=("$tid"); fi
  check "A3 a one-time-code account refused with the password alone" test "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | field error)" = invalid_grant
  if [[ -n "$tid" ]] && kcadm get "users/$tid/credentials" -r oms 2>/dev/null > "$tmp/creds"; then
    otp=$(python3 -c 'import json,sys; print([c["id"] for c in json.load(open(sys.argv[1])) if c["type"]=="otp"][0])' "$tmp/creds") || otp=
    kcadm delete "users/$tid/credentials/$otp" -r oms >/dev/null 2>&1
    check "A3 control: without the one-time code, the same password signs in" test -n "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | field access_token)"
  else
    fail "A3 control: read the one-time-code user's credentials"
  fi
else
  fail "A3 create the one-time-code user"
fi

# L1, L2 lockout after 30 failures (BR-USR-10): the right password is refused like a wrong one; a signed-in user's
# refresh still works; the lock is cleared by the admin. L3 the quick-login check is off.
h=smoke-$(rnd); p=$(newpw l1)
if uid=$(mkuser "$h" "$p"); then
  rt=$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | field refresh_token); printf '%s' "$rt" > "$tmp/rt"
  wrong=$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" wrong-password-0 | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin), sort_keys=True))')
  for i in $(seq 2 30); do password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "wrong-password-$i" >/dev/null; done
  locked=false
  for i in $(seq 1 25); do
    if kcadm get "attack-detection/brute-force/users/$uid" -r oms 2>/dev/null | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin).get("disabled") else 1)'; then locked=true; break; fi
    sleep 0.2
  done
  check "L1 locked after 30 failures" test "$locked" = true
  right=$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin), sort_keys=True))')
  check "L1 the right password while locked: the same answer as a wrong one" test "$right" = "$wrong"
  check "L2 a refresh while locked still works" test -n "$(c "$oidc/token" -d grant_type=refresh_token -d client_id=oms-auth --data-urlencode "client_secret@$(secret_file cs "$OMS_AUTH_CLIENT_SECRET")" --data-urlencode "refresh_token@$tmp/rt" | field access_token)"
  kcadm delete "attack-detection/brute-force/users/$uid" -r oms >/dev/null 2>&1
  check "L1 after the admin clears the lock, the right password works" test -n "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | field access_token)"
else
  fail "L1 create"
fi
h=smoke-$(rnd); p=$(newpw l3)
if uid=$(mkuser "$h" "$p"); then
  for i in 1 2 3; do password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "fast-wrong-$i" >/dev/null; done
  check "L3 quick-login check off: 3 fast failures, then the right password works" test -n "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" "$h" "$p" | field access_token)"
else
  fail "L3 create"
fi
check "S7 an email address as the username refused" test "$(password_grant oms-auth "$OMS_AUTH_CLIENT_SECRET" owner@oms.test "$OMS_LOCAL_USER_PASSWORD" | field error)" = invalid_grant

# A11 stores-service refuses the gateway's token as a user (needs stores-service on 8048; SKIP otherwise)
if curl -s -o /dev/null --max-time 2 http://localhost:8048/ 2>/dev/null; then
  check "A11 stores /v1/store/me/memberships with the oms-gateway token: 401" test "$(c -o /dev/null -w '%{http_code}' -H @<(printf 'Authorization: Bearer %s' "$gw_token") http://localhost:8048/v1/store/me/memberships)" = 401
else
  echo "SKIP A11 stores-service not running on 8048 (the decode check in S3/S4 still holds)"
fi

# E1 the realm as configured (read back after an import)
kcadm get realms/oms 2>/dev/null > "$tmp/realm.json"
check "E1 realm settings (events off, brute force, password rule and list, no email sign-in, idle 2100, rotation, FGAP v2)" python3 -c '
import json, sys
r = json.load(open(sys.argv[1]))
want = {"eventsEnabled": False, "eventsListeners": [], "adminEventsEnabled": False, "bruteForceProtected": True,
        "bruteForceStrategy": "MULTIPLE", "permanentLockout": False, "failureFactor": 30, "waitIncrementSeconds": 60,
        "maxFailureWaitSeconds": 300, "maxDeltaTimeSeconds": 900, "quickLoginCheckMilliSeconds": 0,
        "minimumQuickLoginWaitSeconds": 0, "loginWithEmailAllowed": False, "registrationAllowed": False,
        "ssoSessionIdleTimeout": 2100, "revokeRefreshToken": True, "refreshTokenMaxReuse": 0,
        "adminPermissionsEnabled": True,
        "passwordPolicy": "length(12) and maxLength(128) and notUsername and passwordHistory(3) and passwordBlacklist(oms-common-passwords-v1.txt)"}
bad = {k: r.get(k) for k, v in want.items() if r.get(k) != v}
print("     differs:", bad, file=sys.stderr) if bad else None
sys.exit(1 if bad else 0)' "$tmp/realm.json"
kcadm get authentication/required-actions -r oms 2>/dev/null > "$tmp/ra.json"
check "E1 no required action on by default; VERIFY_PROFILE off" python3 -c '
import json, sys
ra = json.load(open(sys.argv[1]))
sys.exit(0 if not any(a["defaultAction"] for a in ra) and not [a for a in ra if a["alias"] == "VERIFY_PROFILE"][0]["enabled"] else 1)' "$tmp/ra.json"
kcadm get clients -r oms 2>/dev/null > "$tmp/clients.json"
check "E1 clients: admin-cli without password grant, account and admin consoles off, oms-auth-admin without realm-management roles" python3 -c '
import json, sys
c = {x["clientId"]: x for x in json.load(open(sys.argv[1]))}
ok = (not c["admin-cli"]["directAccessGrantsEnabled"] and c["admin-cli"]["publicClient"]
      and not c["account"]["enabled"] and not c["account-console"]["enabled"] and not c["security-admin-console"]["enabled"]
      and c["oms-auth"]["directAccessGrantsEnabled"] and not c["oms-auth"]["serviceAccountsEnabled"]
      and not c["oms-gateway"]["standardFlowEnabled"] and c["oms-gateway"]["serviceAccountsEnabled"])
sys.exit(0 if ok else 1)' "$tmp/clients.json"
aa_id=$(python3 -c 'import json,sys; print([x["id"] for x in json.load(open(sys.argv[1])) if x["clientId"]=="oms-auth-admin"][0])' "$tmp/clients.json")
aa_user=$(kcadm get "clients/$aa_id/service-account-user" -r oms --fields id 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
check "E1 oms-auth-admin's service account holds no client roles" test "$(kcadm get "users/$aa_user/role-mappings" -r oms 2>/dev/null | python3 -c 'import json,sys; print(bool(json.load(sys.stdin).get("clientMappings")))')" = False
ap_id=$(python3 -c 'import json,sys; print([x["id"] for x in json.load(open(sys.argv[1])) if x["clientId"]=="admin-permissions"][0])' "$tmp/clients.json")
kcadm get "clients/$ap_id/authz/resource-server/policy" -r oms 2>/dev/null > "$tmp/pol.json"
perm_id=$(python3 -c 'import json,sys; print([p["id"] for p in json.load(open(sys.argv[1])) if p["name"]=="auth-service-staff"][0])' "$tmp/pol.json" 2>/dev/null || true)
for part in resources scopes associatedPolicies; do
  kcadm get "clients/$ap_id/authz/resource-server/policy/$perm_id/$part" -r oms 2>/dev/null > "$tmp/perm-$part.json" || echo '[]' > "$tmp/perm-$part.json"
done
check "E1 the only grant: oms-auth-admin on the staff group (view-members, manage-members, manage-membership)" python3 -c '
import json, sys
t = sys.argv[1]
ps = {p["name"]: p for p in json.load(open(t + "/pol.json"))}
res = [r["name"] for r in json.load(open(t + "/perm-resources.json"))]
sc = {x["name"] for x in json.load(open(t + "/perm-scopes.json"))}
ap = [x["name"] for x in json.load(open(t + "/perm-associatedPolicies.json"))]
ok = (set(ps) == {"auth-service-staff", "oms-auth-admin-client"} and ps["oms-auth-admin-client"]["logic"] == "POSITIVE"
      and res == [sys.argv[2]] and sc == {"view-members", "manage-members", "manage-membership"}
      and ap == ["oms-auth-admin-client"])
print("     resources=%s scopes=%s policies=%s" % (res, sorted(sc), ap), file=sys.stderr)
sys.exit(0 if ok else 1)' "$tmp" "$staff_gid"
admins=$(kcadm get roles/platform-admin/users -r oms --fields username 2>/dev/null | python3 -c 'import json,sys; print(",".join(sorted(u["username"] for u in json.load(sys.stdin))))')
check "E1 platform.admin holds platform-admin directly (control)" bash -c '[[ ",$1," == *,platform.admin,* ]]' _ "$admins"
# Composite: a role given through the group itself or the realm's default roles counts too.
kcadm get "groups/$staff_gid/members" -r oms --fields id,username 2>/dev/null > "$tmp/members.json"
over=""
for mid in $(python3 -c 'import json,sys; print(" ".join(m["id"] for m in json.load(open(sys.argv[1]))))' "$tmp/members.json"); do
  if ! kcadm get "users/$mid/role-mappings/realm/composite" -r oms 2>/dev/null > "$tmp/comp.json"; then over="$over lookup-failed"; continue; fi
  python3 -c 'import json,sys; sys.exit(0 if any(r["name"]=="platform-admin" for r in json.load(open(sys.argv[1]))) else 1)' "$tmp/comp.json" && over="$over $mid"
done
n=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))))' "$tmp/members.json" 2>/dev/null) || n=0
check "E1 staff has members to check ($n)" test "$n" -ge 3
check "E1 no member of staff ($n) holds platform-admin, directly or through a group or default role" test -z "$over"
# Control for the composite read itself: platform.admin's composite roles hold platform-admin.
if kcadm get "users/$pa/role-mappings/realm/composite" -r oms 2>/dev/null > "$tmp/comp.json"; then
  check "E1 control: the composite read finds platform.admin's role" python3 -c 'import json,sys; sys.exit(0 if any(r["name"]=="platform-admin" for r in json.load(open(sys.argv[1]))) else 1)' "$tmp/comp.json"
else
  fail "E1 control: read platform.admin's composite roles"
fi

# E2 nothing of the above reached Keycloak's log: no handle, no LOGIN_ERROR, no password used here
printf '%s\n' "$OMS_LOCAL_USER_PASSWORD" >> "$tmp/pwlist"
if docker logs --since "$started" "$kc" > "$tmp/kclog" 2>&1; then pass "E2 read Keycloak's log since $started"; else fail "E2 read Keycloak's log"; fi
check "E2 Keycloak's log has no smoke-/totp- handle and no LOGIN_ERROR" bash -c '! grep -Eq "smoke-[0-9a-f]{8}|totp-[0-9a-f]{8}|LOGIN_ERROR" "$1"' _ "$tmp/kclog"
check "E2 Keycloak's log has no password used by this run" bash -c '! grep -F -q -f "$1" "$2"' _ "$tmp/pwlist" "$tmp/kclog"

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
check "S14 bootstrap admin signs in" docker exec "$kc" bash -c \
  '/opt/keycloak/bin/kcadm.sh config credentials --config /tmp/kcadm.config --server http://localhost:8080 --realm master --user "$KC_BOOTSTRAP_ADMIN_USERNAME" --password "$KC_BOOTSTRAP_ADMIN_PASSWORD" >/dev/null 2>&1; rc=$?; rm -f /tmp/kcadm.config; exit $rc'

exit "$failed"
