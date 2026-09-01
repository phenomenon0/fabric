# Research 04 — Inference servers as workers, GPU discovery, Protobuf/BLAKE3/OTel, Go gotchas (2026-09-01)

## 1. Inference servers as `llm.generate` workers

| Server (ver.) | List models | Metadata | Load / unload | Generate | Multi-model? | Notes |
|---|---|---|---|---|---|---|
| **vLLM** 0.28.0 | `GET /v1/models` | ModelCard `max_model_len`; `/metrics` for KV-cache | Base model fixed at `vllm serve`; LoRA only: `/v1/load_lora_adapter`; `/sleep`, `/wake_up` | `/v1/chat/completions` (SSE), `/v1/embeddings`, `/tokenize`, `/health` | **No** — one base model per process | `context_length = max_model_len`; `loaded` true once `/health` 200 |
| **llama-server** (router mode) | `GET /models` (per-model `status: loaded|loading|unloaded`) | `/v1/models[].meta{n_ctx_train, n_params, size}`; `GET /props{n_ctx, modalities}` | `POST /models/load {"model"}`, `/models/unload`; `--models-dir`, `--models-max N` (default 4, LRU) | `/v1/chat/completions` SSE with `timings{}`; `/slots`, `/metrics` | **Yes** (up to `--models-max`) | `/slots` unavailable in router mode (#22373) |
| **Ollama** | `GET /api/tags`; `GET /api/ps` for loaded | `/api/ps[]{size, size_vram, expires_at, context_length}`; `POST /api/show` → `capabilities[]` | Load: `POST /api/generate {"model"}`; unload: `"keep_alive": 0` | `/api/chat` NDJSON; OpenAI `/v1/chat/completions` SSE | **Yes** — `OLLAMA_MAX_LOADED_MODELS` default 3×GPUs | `OLLAMA_CONTEXT_LENGTH` default 4096; `OLLAMA_KEEP_ALIVE` 5m |
| **llama-swap** (Go) | `GET /v1/models` | proxy `GET /upstream/{id}/v1/models` or `/props` | Load = any request naming the model; `POST /api/models/unload/{id}`; `hooks.on_startup.preload` | Passthrough `/v1/*` | **Yes via groups** | `GET /running` → `state ∈ ready, starting, stopping, stopped, shutdown`. Config: `models.<id>.{cmd, proxy, aliases, ttl, concurrencyLimit}`; `groups.<id>.{members, swap, exclusive, persistent}` |
| **LM Studio** 0.4.x | `GET /api/v1/models` | `{key, quantization, size_bytes, max_context_length, format gguf|mlx, capabilities{vision}, loaded_instances[{id, config.context_length}]}` | `POST /api/v1/models/load {model, context_length}` → `{instance_id, load_time_seconds}`; `/api/v1/models/unload` | OpenAI `/v1/chat/completions` on :1234 (SSE); `Authorization: Bearer $LM_API_TOKEN` | **Yes** | JIT load on first request, default TTL 60 min; Auto-Evict |
| **mlx_lm.server** | `GET /v1/models` (HF cache scan) | **None** — read `config.json` `max_position_embeddings` yourself | Per-request `"model"` swaps in place; one model at a time | `/v1/chat/completions` SSE; `/health` | **No** (last-requested wins) | treat as swap server with TTL=∞ |

Adapter design: every server speaks OpenAI SSE for generate → one HTTP client; discovery is per-server. Advertise `loaded` from `/api/ps`, `/models`, `/running`, `loaded_instances`; `swap_ttl_s` for swap servers so the scheduler prefers resident models.

## 2. vLLM parallelism

`--tensor-parallel-size N`, `--pipeline-parallel-size N`, `--data-parallel-size N`, `--enable-expert-parallel`, `--distributed-executor-backend {mp|ray}`. Single host: scheduler only needs "N visible GPUs on one box" (`CUDA_VISIBLE_DEVICES`). Externally load-balanced DP: launch each rank as its own process (`--data-parallel-rank i --port 800i`), treat each as a separate worker. Multi-node via Ray or mp `--nnodes`. Not needed for this fleet.

## 3. GPU discovery per platform

| Platform | Method | Go lib |
|---|---|---|
| NVIDIA Linux | `nvml.Init()`, `DeviceGetCount`, `DeviceGetMemoryInfo` (dlopens `libnvidia-ml.so`, cgo) | `github.com/NVIDIA/go-nvml/pkg/nvml` v0.13.3-1. Fallback: `nvidia-smi --query-gpu=name,memory.total,memory.used --format=csv,noheader,nounits` |
| Apple Silicon | `unix.SysctlUint64("hw.memsize")`; GPU budget ≈ 75% of RAM for ≥64 GB, ~66% below, unless `sysctl iogpu.wired_limit_mb` set | `golang.org/x/sys/unix` (no cgo). M3 Ultra 96 GB → ~72 GB VRAM |
| Jetson | NVML **not supported**. Detect via `/proc/device-tree/model`; VRAM = `/proc/meminfo MemTotal` (unified); usage = `tegrastats` | stdlib |
| No dGPU | `gpu: 0` | — |

## 4. Recommended self-advertisement

```yaml
node: mac-studio
resources: {cpu: 32, ram_bytes: 103079215104, gpu: 1, vram_bytes: 77309411328, accel: metal}
capabilities:
  - name: llm.generate
    attrs: {model: qwen3-30b-a3b, context_length: 32768, quant: 4bit, format: mlx,
            loaded: true, server: lmstudio, swap: false, api: openai}
  - name: llm.generate
    attrs: {model: gemma4-27b, context_length: 131072, loaded: false, swap_ttl_s: 3600}
  - {name: llm.embed, attrs: {model: nomic-embed-text, dim: 768, loaded: true}}
---
node: linux-ws
resources: {cpu: 24, ram_bytes: 68719476736, gpu: 1, vram_bytes: 25769803776, accel: cuda}
capabilities:
  - {name: llm.generate, attrs: {model: qwen3-30b, context_length: 65536, loaded: true, server: llama-swap, group: gpu}}
  - {name: vision.detect, attrs: {model: yolo11x, min_vram_bytes: 4294967296, batch_max: 32}}
  - {name: image.generate, attrs: {server: comfyui, preset: flux2-klein}}
  - {name: ffmpeg.transcode, attrs: {hwaccel: nvenc, codecs: [h264, hevc, av1]}}
```
Matching: exact on `name`, key=value on strings, `>=` on ints; `loaded`/`vram_free` are hints refreshed on heartbeat.

## 5. Protobuf / BLAKE3 / OTel

**Protobuf.** protobuf v36.0 released Aug 20 2026. Editions 2023 and 2024 are released; **Edition 2026 is still in development** — the ChatGPT plan's claim is wrong; use `edition = "2024"`. Go: `google.golang.org/protobuf` **v1.36.12**; **buf v1.72.0**. CI: `bufbuild/buf-action@v1` runs build/lint/format/breaking. Schema fingerprint at runtime:

```go
fdp := protodesc.ToFileDescriptorProto(m.ProtoReflect().Descriptor().ParentFile())
b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(fdp)
fp := blake3.Sum256(b) // key by string(md.FullName()) -> fp
```
Stable across builds; changes on any edit to the file. Debug JSON: `protojson.MarshalOptions{Multiline: true, UseProtoNames: true}`.

**BLAKE3.** `github.com/zeebo/blake3` v0.2.4 (SSE4.1/AVX2, NEON): ~4 GB/s x86, ~2 GB/s NEON. `lukechampine.com/blake3` has no arm64 asm (~490 MB/s). Pick **zeebo**. v0 CAS: `objects/<hex[0:2]>/<hex[2:]>`, write temp + `rename`, verify on read; `ObjectRef{hash [32]byte, size uint64}`. iroh-blobs later for verified range streaming (Bao outboard).

**OTel.** `go.opentelemetry.io/otel` **v1.46.0**; v1.47.0-rc.1 promotes `otel/log` to stable — pin 1.47.0 when final. `propagation.MapCarrier` is `map[string]string`, so a proto `map<string,string> trace` field needs no adapter:

```go
prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
if req.Trace == nil { req.Trace = map[string]string{} }
prop.Inject(ctx, propagation.MapCarrier(req.Trace))          // send
ctx = prop.Extract(ctx, propagation.MapCarrier(req.Trace))   // receive
ctx, span := tracer.Start(ctx, "fabric.exec", trace.WithSpanKind(trace.SpanKindServer))
defer span.End()
```

## 6. Go gotchas (1.25 installed; 1.27.1 released 2026-09-01)

- **No generic methods in 1.25** → `Do[O any](ctx, cap, in, opts...) (O, error)` must be package-level. 1.27 adds generic methods but interface methods still can't have type params.
- `O` never inferred from return position: callers write `Do[Reply](…)`.
- `iter.Seq2[T, error]`: yield loop must clean up on early `break`; `iter.Pull` requires `stop()`.
- `context.WithoutCancel(ctx)` for post-reply work (blob upload, trace flush).
- `testing/synctest.Test` GA in 1.25; use `net.Pipe`/in-memory transports in bubbles.
- 1.25 GOMAXPROCS cgroup-aware; `encoding/json/v2` experimental in 1.25, default in 1.27.
- cgo needed for NVML and Metal; keep behind build tags so edge/VM binaries stay pure Go.

## Sources
vLLM docs (online_serving, parallelism_scaling, data_parallel_deployment); llama.cpp tools/server README + HF model-management blog; Ollama api.md/ps/faq; llama-swap README + wiki; LM Studio REST docs; mlx-lm SERVER.md; NVIDIA/go-nvml; NVIDIA forums Jetson NVML thread; Apple Metal recommendedMaxWorkingSetSize; protobuf v36.0 release + editions overview; buf releases + buf-action; zeebo/blake3, lukechampine/blake3, iroh-blobs DESIGN.md; opentelemetry-go CHANGELOG; go.dev release notes 1.25/1.26/1.27.
