#!/usr/bin/env bash
# Prints an access token for a local user. Only the token goes to stdout; status goes to stderr. Never paste a token
# into a chat or a ticket.
#
# Usage (from docker/, Keycloak running): TOKEN=$(./keycloak/get-token.sh <client> <user>)
#   client: oms-admin: platform admins, through Keycloak's sign-in page (authorization code + PKCE S256; ADR 0008)
#           oms-auth:  staff, through the password grant, as auth-service does (ADR 0009); no openid scope
#   user:   platform.admin | owner | manager | staff (password OMS_LOCAL_USER_PASSWORD from the secrets files),
#           or any other user (oms-auth only): the password is asked on the terminal, never taken from an argument
#           or a variable (shell history)
# Service clients (order-service, cart-service, ops, oms-gateway, oms-auth-admin) use client credentials instead: docs/local-data.md.
#
# It reads the login form of the pinned Keycloak version (docker-compose.yml); re-check it on an image bump.
set -euo pipefail

client=${1:?usage: get-token.sh <oms-admin|oms-auth> <user>}
user=${2:?usage: get-token.sh <oms-admin|oms-auth> <user>}
here=$(cd "$(dirname "$0")" && pwd)
# KC_URL points the script at another Keycloak (a throwaway test container); the stack's is http://localhost:8180.
base=${KC_URL:-http://localhost:8180}/realms/oms/protocol/openid-connect

# The same layering as docker-compose.yml: the example first, then the git-ignored override.
set -a
. "$here/secrets/keycloak.env.example"
if [[ -f "$here/secrets/keycloak.env" ]]; then . "$here/secrets/keycloak.env"; fi
set +a

case "$client" in
  oms-admin|oms-auth) ;;
  *) echo "get-token: unknown client $client (oms-admin or oms-auth)" >&2; exit 2 ;;
esac

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
chmod 700 "$tmp"
# Credentials go through files, never on the command line (visible in ps).
case "$user" in
  platform.admin|owner|manager|staff) printf '%s' "$OMS_LOCAL_USER_PASSWORD" > "$tmp/password" ;;
  *)
    if [[ "$client" != oms-auth ]]; then echo "get-token: $client takes the fixed local users only" >&2; exit 2; fi
    IFS= read -rs -p "Password for $user: " pw < /dev/tty; echo >&2
    printf '%s' "$pw" > "$tmp/password"; unset pw ;;
esac

if [[ "$client" == oms-auth ]]; then
  printf '%s' "$OMS_AUTH_CLIENT_SECRET" > "$tmp/secret"
  curl -sS --max-time 10 "$base/token" --data-urlencode grant_type=password --data-urlencode client_id=oms-auth \
    --data-urlencode "client_secret@$tmp/secret" --data-urlencode "username=$user" \
    --data-urlencode "password@$tmp/password" | python3 -c '
import json, sys
body = json.load(sys.stdin)
if "access_token" not in body:
    sys.exit("get-token: sign-in refused: %s" % body.get("error", "unknown error"))
print(body["access_token"])'
  exit 0
fi

redirect=http://localhost:8199/cb

b64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
verifier=$(openssl rand 48 | b64url)
challenge=$(printf '%s' "$verifier" | openssl dgst -sha256 -binary | b64url)
state=$(openssl rand 16 | b64url)

c() { curl -sS --max-time 10 -b "$tmp/jar" -c "$tmp/jar" "$@"; }

login_page=$(c -G "$base/auth" --data-urlencode "client_id=$client" --data-urlencode "response_type=code" \
  --data-urlencode "scope=openid" --data-urlencode "redirect_uri=$redirect" --data-urlencode "state=$state" \
  --data-urlencode "code_challenge=$challenge" --data-urlencode "code_challenge_method=S256")
action=$(printf '%s' "$login_page" | sed -n 's/.*id="kc-form-login"[^>]*action="\([^"]*\)".*/\1/p' | head -1)
if [[ -z "$action" ]]; then
  action=$(printf '%s' "$login_page" | sed -n 's/.*action="\([^"]*login-actions\/authenticate[^"]*\)".*/\1/p' | head -1)
fi
if [[ -z "$action" ]]; then
  echo "get-token: no login form (is Keycloak up, and is the redirect registered for $client?)" >&2
  exit 1
fi
action=${action//&amp;/&}

location=$(c -o /dev/null -D - "$action" --data-urlencode "username=$user" \
  --data-urlencode "password@$tmp/password" --data-urlencode "credentialId=" \
  | tr -d '\r' | sed -n 's/^[Ll]ocation: //p' | head -1)
if [[ "$location" != "$redirect"\?* ]]; then
  echo "get-token: sign-in failed for $user (no redirect to $redirect; wrong user or password?)" >&2
  exit 1
fi
query=${location#*\?}
param() { printf '%s' "$query" | tr '&' '\n' | sed -n "s/^$1=//p" | head -1; }
if [[ "$(param state)" != "$state" ]]; then echo "get-token: state mismatch" >&2; exit 1; fi
code=$(param code)
if [[ -z "$code" ]]; then echo "get-token: no code in the redirect" >&2; exit 1; fi

form=(--data-urlencode "grant_type=authorization_code" --data-urlencode "code=$code"
      --data-urlencode "redirect_uri=$redirect" --data-urlencode "client_id=$client"
      --data-urlencode "code_verifier=$verifier")
c "$base/token" "${form[@]}" | python3 -c '
import json, sys
body = json.load(sys.stdin)
if "access_token" not in body:
    sys.exit("get-token: token request refused: %s" % body.get("error", "unknown error"))
print(body["access_token"])'
