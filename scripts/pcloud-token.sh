#!/usr/bin/env bash
# Signs in to pCloud with your own pCloud app (https://docs.pcloud.com/my_apps/) and saves the
# OAuth access token for the core, without it or the app's secret ever appearing on a command
# line, in a log or on screen.
#
#   scripts/pcloud-token.sh [--redirect-uri URI]
#
# Asks for the app's Client ID and Client secret (or takes $PCLOUD_CLIENT_ID and
# $PCLOUD_CLIENT_SECRET), prints a pCloud sign-in link, and takes back the code pCloud shows, or
# the whole address of the page it sends you to. It then trades the code for a token, checks which
# region the account is in, and writes:
#
#   $COF_SECRETS_DIR/pcloud-token   (default ~/.config/chance-of-files, mode 600)
#
# which deploy/k8s/apply.sh puts in the Secret. Set [pcloud] api in config.toml to the API host it
# prints. pCloud's tokens don't expire; revoke one in pCloud under Settings, Apps. The client
# secret is only needed here, once: keep it in your password manager, not in the cluster.
#
# --redirect-uri: the Redirect URI you set on the app, if pCloud insists on one. Any address works
# (http://localhost is fine); the page won't load, and you paste its address back here.
#
# Needs bash, curl and python3.
set -euo pipefail

redirect=""
while [ $# -gt 0 ]; do
  case $1 in
    --redirect-uri) redirect=$2; shift 2 ;;
    -h | --help) sed -n '2,24p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown argument $1" >&2; exit 2 ;;
  esac
done
secrets=${COF_SECRETS_DIR:-$HOME/.config/chance-of-files}
mkdir -p "$secrets"
chmod 700 "$secrets"

id=${PCLOUD_CLIENT_ID:-}
secret=${PCLOUD_CLIENT_SECRET:-}
[ -n "$id" ] || read -rp "pCloud app Client ID: " id
[ -n "$secret" ] || { read -rsp "pCloud app Client secret (not shown): " secret; echo; }
[ -n "$id" ] && [ -n "$secret" ] || { echo "need both the Client ID and the secret" >&2; exit 1; }

urlencode() { python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$1"; }
url="https://my.pcloud.com/oauth2/authorize?client_id=$(urlencode "$id")&response_type=code"
[ -z "$redirect" ] || url="$url&redirect_uri=$(urlencode "$redirect")"
cat <<EOF

1. Open this link and allow the app:

   $url

2. Paste the code pCloud shows, or the whole address of the page it sent you to.
EOF
read -rp "Code or address: " answer
answer=$(printf %s "$answer" | tr -d '[:space:]')

# From an address: code and hostname from its query; from a bare code: just the code.
read -r code host < <(python3 -c '
import sys, urllib.parse
text = sys.argv[1]
if "code=" in text:
    q = urllib.parse.parse_qs(urllib.parse.urlsplit(text).query or text.split("?", 1)[-1])
    print(q.get("code", [""])[0] or "-", q.get("hostname", [""])[0] or "-")
else:
    print(text or "-", "-")
' "$answer")
[ "$code" != - ] || { echo "no code in what you pasted" >&2; exit 1; }
[ "$host" = - ] && host=""

# Secrets travel to curl on stdin (-K -), never as arguments that `ps` would show.
api() { # api HOST METHOD, with curl config lines on stdin
  curl -fsS --max-time 30 -K - "https://$1/$2"
}
json() { python3 -c 'import json, sys; d = json.load(sys.stdin); print(d.get(sys.argv[1], ""))' "$1"; }

token=""
for h in ${host:-api.pcloud.com eapi.pcloud.com}; do
  case $h in api.pcloud.com | eapi.pcloud.com) ;; *) echo "unexpected pCloud host $h" >&2; exit 1 ;; esac
  answer=$(printf 'data-urlencode = "client_id=%s"\ndata-urlencode = "client_secret=%s"\ndata-urlencode = "code=%s"\n' \
    "$id" "$secret" "$code" | api "$h" oauth2_token) || continue
  token=$(json access_token <<<"$answer")
  [ -n "$token" ] && break
  echo "pCloud ($h) said: $(json error <<<"$answer")" >&2
done
unset secret
[ -n "$token" ] || { echo "couldn't get a token; the code works once and expires quickly, so start again" >&2; exit 1; }

# The account lives in one region; only that region's API knows the token.
region=""
for h in api.pcloud.com eapi.pcloud.com; do
  info=$(printf 'data-urlencode = "access_token=%s"\n' "$token" | api "$h" userinfo) || continue
  if [ "$(json result <<<"$info")" = 0 ]; then
    region=$h
    email=$(json email <<<"$info")
    break
  fi
done
[ -n "$region" ] || { echo "got a token, but neither pCloud region accepts it" >&2; exit 1; }

(umask 077 && printf %s "$token" >"$secrets/pcloud-token")
unset token
cat <<EOF

Signed in as $email. Saved the token to $secrets/pcloud-token.
In config.toml:

  [pcloud]
  api = "$region"

Then run deploy/k8s/apply.sh --rotate <overlay> to put it in the cluster.
EOF
