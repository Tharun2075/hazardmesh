#!/usr/bin/env bash
# guard-scan.sh: run before every push.
#   tools/guard-scan.sh                 secrets mode: scan every tracked/untracked (not ignored) file
#                                       for passwords, keys, tokens, IP literals and creds in URLs.
#   tools/guard-scan.sh [phrases] PATH..  guardrail mode (PLAN E11): STAY-AWAY phrases must have 0 hits,
#                                       each MUST-ACKNOWLEDGE set must have >= 1 hit.
# Prints file:line and the rule name only, never the matched value. Exit 1 on any finding.
set -uo pipefail
ROOT="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$ROOT"
SELF="tools/guard-scan.sh"

secrets_mode() {
  local fail=0
  local files
  files="$(git ls-files -co --exclude-standard | grep -v -x "$SELF" || true)"
  [ -z "$files" ] && { echo "guard-scan: no files"; return 0; }
  # name|extended regex
  local rules=(
    "private-key|-----BEGIN [A-Z ]*PRIVATE KEY-----"
    "aws-key|AKIA[0-9A-Z]{16}"
    "github-token|gh[pousr]_[A-Za-z0-9]{30,}"
    "api-key-prefix|(sk|pk|rk)-[A-Za-z0-9_-]{20,}"
    "creds-in-url|[a-zA-Z][a-zA-Z0-9+.-]*://[^/[:space:]:@\"']+:[^/[:space:]@\"']+@"
    "ipv4-literal|(^|[^0-9.])([0-9]{1,3}\.){3}[0-9]{1,3}([^0-9.]|$)"
    "secret-assignment|(password|passwd|pwd|secret|token|api[_-]?key)[\"']?[[:space:]]*[:=][[:space:]]*[\"']?[^[:space:]\"'\$<{(]{6,}"
  )
  local r name re hits
  for r in "${rules[@]}"; do
    name="${r%%|*}"; re="${r#*|}"
    # shellcheck disable=SC2086
    hits="$(printf '%s\n' "$files" | tr '\n' '\0' | xargs -0 grep -I -n -i -E -- "$re" 2>/dev/null \
      | grep -v -E '127\.0\.0\.1|0\.0\.0\.0|guard-scan: allow' \
      | { if [ "$name" = secret-assignment ]; then grep -v -E 'os\.environ|getenv|process\.env|secret-get'; else cat; fi; } \
      | cut -d: -f1,2 || true)"
    if [ -n "$hits" ]; then
      fail=1
      while IFS= read -r h; do echo "FINDING $name $h"; done <<< "$hits"
    fi
  done
  if command -v gitleaks >/dev/null 2>&1 && git rev-parse HEAD >/dev/null 2>&1; then
    if ! gitleaks detect --source . --no-banner --redact >/dev/null 2>&1; then
      echo "FINDING gitleaks (run: gitleaks detect --source . --no-banner --redact)"; fail=1
    fi
  fi
  if [ "$fail" = 0 ]; then echo "guard-scan secrets: clean ($(printf '%s\n' "$files" | wc -l | tr -d ' ') files)"; fi
  return $fail
}

phrases_mode() {
  [ $# -eq 0 ] && { echo "usage: $0 phrases PATH..."; return 2; }
  local fail=0 p hits
  local stay=(
    "automatically terminate" "auto-penalize drivers" "fire the driver"
    "emotion recognition" "detect driver mood"
    "track without their knowledge" "covert tracking" "secretly monitor"
    "track children's behaviour" "target ads to students"
    "bypass the speed limiter" "spoof GPS" "disable the panic button"
    "certified safe" "guaranteed accident prevention" "approved by RTO"
    "safe to ignore" "keep driving"
    "military base geofence" "border surveillance"
    "pilot with a fleet" "deployed with customers" "real-world validated"
    "insurance quote" "premium calculated"
    "endorsed by Bosch" "official Condense product"
  )
  for p in "${stay[@]}"; do
    hits="$(grep -r -I -n -i -F -- "$p" "$@" 2>/dev/null | cut -d: -f1,2 || true)"
    if [ -n "$hits" ]; then fail=1; while IFS= read -r h; do echo "STAY-AWAY \"$p\" $h"; done <<< "$hits"; fi
  done
  # MUST-ACKNOWLEDGE sets; "opt:" sets are reported but do not fail (EV / human-contact only).
  local sets=(
    "synthetic data|simulated telemetry|no personal data"
    "human in the loop|human review|human oversight"
    "DPDP|Digital Personal Data Protection|data minimisation"
    "AIS-140|emergency button|control room"
    "false positive|false alarm rate|recall"
    "driver consent|worker rights|transparent scoring"
    "open data|OpenStreetMap|licensed map data"
    "prototype|not a certified|proof of concept"
    "opt:State Nodal Agency|EV Yatra|BEE guidelines"
    "opt:informed consent|anonymised|delete after"
    "opt:third-party|bystander|blurred"
  )
  local s opt alts found a
  for s in "${sets[@]}"; do
    opt=0; [ "${s#opt:}" != "$s" ] && { opt=1; s="${s#opt:}"; }
    found=0
    IFS='|' read -r -a alts <<< "$s"
    for a in "${alts[@]}"; do
      if grep -r -I -q -i -F -- "$a" "$@" 2>/dev/null; then found=1; break; fi
    done
    if [ "$found" = 0 ]; then
      if [ "$opt" = 1 ]; then echo "info: optional set missing: $s"; else echo "MUST-ACK missing: $s"; fail=1; fi
    fi
  done
  [ "$fail" = 0 ] && echo "guard-scan phrases: clean"
  return $fail
}

case "${1:-secrets}" in
  secrets) secrets_mode ;;
  phrases) shift; phrases_mode "$@" ;;
  *) if [ -e "$1" ] || [ -e "${2:-/nonexistent}" ]; then phrases_mode "$@"; else   # PLAN E11 form: guard-scan.sh PATH...
       echo "usage: $0 [secrets | phrases PATH... | PATH...]"; exit 2; fi ;;
esac
