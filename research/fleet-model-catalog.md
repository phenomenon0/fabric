# Fleet model catalog — v0 (2026-09-04)

Three layers, deliberately:
1. **Warm** = fabric advert rows (resident/loaded only, truthful, no bloat).
2. **Catalog** = what exists on disk + what each server can serve on demand.
3. **Load** = pull a catalog model up when needed (on-demand, then it advertises).

---

## OMEN (fedora, 3090 24GB)

**Disk (~/.local/share/models/, 18 ggufs):** LFM2.5-2.6B-Q4_K_M, LFM2.5-8B-A1B-Q4_K_M,
Qwen3.6-27B-UD-Q4_K_XL, Qwen3.6-35B-A3B-UD-IQ4_XS, Qwen3.5-9B-Q4_K_M, Qwen2.5-7B/3B/1.5B,
Nanbeige4.2-3B (heretic + official), gemma-4-e4b-it-obliterated, Ternary-Bonsai-27B-PQ2_0 (+mmproj),
Llama-3.2-1B + smalls.

**Server:** llama-swap :8080 (localhost). Catalog (served ids): bonsai-27b, lfm2.5-2.6b,
lfm2.5-8b-a1b, nanbeige, qwen3.5-35b, qwen3.5-9b, qwen3.6 — **spawns on first request** (native
on-demand; config ~/.config/llama-swap/config.yaml, all bound 127.0.0.1).
**Resident now:** lfm2.5-2.6b (:10002). Bench leftover LFM2.5-350M on :8095.
**On fabric:** llamaswap node (lfm2.5-2.6b, locality=local state=warm) + openrouter + cerebras.

## DEPTHS-MAC (M3 Ultra 96GB)

**Servers:**
- **LM Studio :1234** (library: qwen3.6-35b-a3b, qwen3.8-27b, gemma-4-e4b, qwen3-vl-30b-a3b,
  bonsai-27b, nomic-embed). **Resident now:** gemma-4-e4b 6.9GB, qwen3.6-35b 20.4GB,
  qwen3.8-27b 16.1GB (via `~/.lmstudio/bin/lms`). **On-demand:** `lms load <id>` (cold ~30-60s;
  TTL eviction ~1h idle — reload or keep traffic).
- **llama-app "llama serve" :9931** (models-max 1, auto-swap): catalog auto-generated from HF
  cache at ~/Library/Application Support/Llama/models.ini (e.g. DimInfer/Qwen3.8-27B-Dspark-v1
  BF16/Q8_0); user additions in ~/.config/llama/models.user.ini. On-demand = request a catalog id.
- **:8093 minicpmv4.6** (vision, resident, standalone). **:8090 beetle coder wrapper** (Python,
  dedicated). HF cache holds more quant models than listed (models.ini is the live catalog).
**On fabric:** depths-mac-llm node = LM Studio rows (3 warm now), depths-mac = probe.

## FEDORA-1 (10.0.0.21)

**Disk (~/fabric/models/):** lfm2.5-1.2b-instruct-q4_k_m, qwen2.5-0.5b-instruct-q4_k_m,
ggml-base.en.bin (whisper). **Servers:** llama-server :8081 (qwen2.5-0.5b), :8082 (lfm2.5-1.2b),
both 127.0.0.1-only — **NOT on fabric**. **On-demand:** static ports; add a fabric openai/llamaswap
worker against them to expose. On fabric: probe only.

## PI 4 (10.55.0.1) — dark. iPad island (10.0.40.x) — dark. PIXEL 6A (island leader, fleet console, camera, halgw host) — dark: no adb, no island ping, no tailnet (2026-09-04).

---

## Broadcast rule (progressive, no agent bloat)

- Fabric advert rows == **resident only** (what we just fixed: 3 lmstudio rows, 7 openrouter
  allowlist, NOT the 400-model catalogs).
- Per-server catalogs stay queryable at their own endpoints (/v1/models, models.ini, lms ps,
  llama-swap config) — pull when needed, never pushed into agent context.
- To make a cold model warm: llama-swap = just request it (spawns); LM Studio = `lms load`;
  llama-app = request a models.ini id; fedora-1 = add a worker.
