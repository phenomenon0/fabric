#!/usr/bin/env bash
# One real call per deployed worker in the live cell. Read-only capabilities
# only (probe.echo, llm.generate); host.resource writes and agent.run takes
# minutes, so neither is here. Exit 1 if any call fails.
#
#   scripts/smoke-live.sh            # from the worktree that holds dist/fabric
#   FABRIC_DB=… FABRIC_HTTP=… …      # override the cell defaults below
set -u
FABRIC=${FABRIC:-./dist/fabric}
CELL=(-nats "${FABRIC_NATS:-nats://127.0.0.1:4226}"
      -creds "${FABRIC_CREDS:-/tmp/fabric-live/auth/coordinator.creds}"
      -db "${FABRIC_DB:-/tmp/fabric-live/fabric.db}"
      -http "${FABRIC_HTTP:-127.0.0.1:4281}")
PONG='{"messages":[{"role":"user","content":"Reply with the single word pong."}],"max_tokens":8}'
fail=0

# check <label> <capability> <json> <attr>...   attrs pin the call to one worker
check() {
  local label=$1 cap=$2 json=$3; shift 3
  local attrs=() a out rc t0 t1
  for a in "$@"; do attrs+=(-attr "$a"); done
  t0=$(date +%s%N)
  out=$(timeout 150 "$FABRIC" "${CELL[@]}" "${attrs[@]}" call "$cap" "$json" 2>&1); rc=$?
  t1=$(date +%s%N)
  printf '%-4s %-14s %-12s %6.1fs  %s\n' "$([ $rc -eq 0 ] && echo ok || echo FAIL)" \
    "$label" "$cap" "$(( (t1 - t0) / 1000000 ))e-3" "$(tail -n1 <<<"$out" | cut -c1-100)"
  [ $rc -eq 0 ] || fail=1
}

check omen        probe.echo   '{}'     node=fedora
check depths-mac  probe.echo   '{}'     node=depths-mac
check fedora-1    probe.echo   '{}'     node=fedora-1
check fedora-1    llm.generate "$PONG"  server=fedora1
check depths-mac  llm.generate "$PONG"  server=lmstudio model=google/gemma-4-e4b
check llama-swap  llm.generate "$PONG"  server=llama-swap model=qwen3.6
check openrouter  llm.generate "$PONG"  server=openrouter model=google/gemini-3.8-flash
check cerebras    llm.generate "$PONG"  server=cerebras model=qwen-3.8-27b
exit $fail
