#!/usr/bin/env bash
# Run a local command with its secrets injected from Bitwarden Secrets Manager,
# so no secret sits in a file on disk (docs/secrets.md, "Local").
#
#   tools/secrets/bws-run.sh uv run python src/main.py verify-catalog
#   tools/secrets/bws-run.sh --check      # names missing in Bitwarden or .env.example
#
# The secrets come from `bws run`: every secret the machine account can read
# becomes an environment variable named after its key. The names are the empty
# ones in .env.example; the names with a value there are settings, exported
# here as defaults unless already set.
#
# The access token: $BWS_ACCESS_TOKEN if set; otherwise, when the Bitwarden
# Password Manager CLI is unlocked ($BW_SESSION set), the password of the vault
# item $VOLTLAKE_BWS_TOKEN_ITEM (default voltlake-local-bws-read). Neither the
# token nor BW_SESSION reaches the command itself.
#
# Without Bitwarden, the plain .env still works: `uv run --env-file .env ...`.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
example="${VOLTLAKE_ENV_EXAMPLE:-$repo_root/.env.example}"
token_item="${VOLTLAKE_BWS_TOKEN_ITEM:-voltlake-local-bws-read}"

die() {
  echo "bws-run: $*" >&2
  exit 1
}

usage() {
  sed -n '2,8p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

ensure_token() {
  [ -n "${BWS_ACCESS_TOKEN:-}" ] && return 0
  if command -v bw >/dev/null 2>&1 && [ -n "${BW_SESSION:-}" ]; then
    BWS_ACCESS_TOKEN="$(bw get password "$token_item")" ||
      die "could not read the vault item '$token_item' (bw unlock, then bw sync?)"
    export BWS_ACCESS_TOKEN
    return 0
  fi
  die "no access token. Either export BWS_ACCESS_TOKEN, or run
  export BW_SESSION=\"\$(bw unlock --raw)\"
so this script reads it from the vault item '$token_item' (docs/secrets.md)."
}

# Names in .env.example with an empty value: the secrets.
secret_names() {
  sed -nE 's/^([A-Za-z_][A-Za-z0-9_]*)=[[:space:]]*$/\1/p' "$example" | LC_ALL=C sort -u
}

# Names in .env.example with a value: settings, exported unless already set.
export_defaults() {
  local line name value
  while IFS= read -r line; do
    name="${line%%=*}"
    value="${line#*=}"
    if [ -z "${!name+set}" ]; then
      export "$name=$value"
    fi
  done < <(sed -nE '/^[A-Za-z_][A-Za-z0-9_]*=[^[:space:]]/p' "$example")
}

check() {
  local registered expected
  # Only the keys leave this pipe; the values are dropped in python3.
  registered="$(bws secret list --output json |
    python3 -c 'import json, sys; print("\n".join(sorted({s["key"] for s in json.load(sys.stdin)})))')" ||
    die "bws secret list failed"
  expected="$(secret_names)"
  echo "Missing in Bitwarden (empty in .env.example, no secret of that name):"
  LC_ALL=C comm -23 <(echo "$expected") <(echo "$registered") | sed 's/^/  /'
  echo "Not in .env.example (registered in Bitwarden only):"
  LC_ALL=C comm -13 <(echo "$expected") <(echo "$registered") | sed '/^$/d; s/^/  /'
}

[ "$#" -gt 0 ] || usage
command -v bws >/dev/null 2>&1 || die "bws is not installed (docs/secrets.md, \"Local\")"
[ -f "$example" ] || die "no $example"

case "$1" in
  -h | --help) usage ;;
  --check)
    ensure_token
    check
    ;;
  *)
    ensure_token
    export_defaults
    [ "$1" = "--" ] && shift
    [ "$#" -gt 0 ] || usage
    # bws runs the command through bash -c; %q keeps each argument whole.
    cmd="$(printf '%q ' "$@")"
    exec env -u BW_SESSION bws run --shell bash -- "unset BWS_ACCESS_TOKEN; exec $cmd"
    ;;
esac
