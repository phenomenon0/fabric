# Research 06 — ML workloads → capabilities, and what is actually running on omen (2026-09-01)

## Hardware

**16 cores / x86_64 · 30 GiB RAM (22 used, swap 31 GiB with 30 GiB used — memory pressure) · 1× RTX 3090, 24576 MiB VRAM, 23945 MiB in use.**

**VRAM is at 97% right now.** Occupants: `llama-server` Qwen3.6-35B 16964 MiB, mini-exa embedder (vLLM venv) 2754 MiB, parakeet ASR 1116 MiB, voice agent 1072 MiB, ~1 GiB desktop. A worker advertising `vram` must treat it as a contended pool with an existing arbiter (llama-swap), not free capacity.

## Table A — Workloads → capabilities

| Workload | What it is | Capability | Resources | Entrypoint | Ready to wrap? |
|---|---|---|---|---|---|
| `sam3` | Meta SAM 3 segmentation, checkpoints present (~3.4 GB) | `vision.segment` | GPU ~4–6 GB | Python pkg | needs server |
| `ltx-video` | LTX-2 video gen; own ComfyUI; models on external drive | `video.generate` | GPU 15–17 GB | ComfyUI API | needs server (exclusive GPU) |
| `kohya_ss` | LoRA/Dreambooth/SDXL training | `image.train_lora` | GPU 8–24 GB, hours | `gui.sh`, sd-scripts CLI | yes (CLI, long job) |
| `diffportrait360` | 360° portrait view synthesis | `image.portrait_360` | GPU heavy | research scripts | no |
| `LAM_Audio2Expression` | Audio → ARKit blendshapes | `avatar.audio2expression` | GPU small | `inference.py`, streaming variant | yes |
| `Audio2Face-3D-SDK` | NVIDIA audio→face/emotion, TensorRT | `avatar.audio2face`, `audio.emotion` | GPU + TensorRT | C++ SDK | needs server |
| `voice-clone-lab` | Chatterbox + LongCat-AudioDiT | `tts.clone` | GPU ~8 GB | env dirs | needs server |
| `voice-crucible` | Measurement harness for live voice stack | `eval.voice_turn` | CPU + existing servers | `crucible/`, `bench/` | yes |
| `ng-tts` | Nigerian TTS (Yoruba/Hausa/Igbo) VITS | `tts.speak.ng` / `tts.train` | GPU train | `Makefile` | yes (make) |
| `whisper-ui` | Next.js transcription UI | — | none | — | no |
| `instant-ngp` | NeRF/SDF, built | `3d.nerf_train` | GPU 6–12 GB | binary | yes (CLI) |
| `colmap` | SfM/MVS, built | `3d.photogrammetry` | GPU optional | CLI | yes (CLI) |
| `3d` | Bambu A1 telemetry + slicer automation | `print.slice`, `print.telemetry` | CPU | python pkg | yes |
| `strata`/`strata_v2`/`qwen_strata` | MCTS + macro-mining over SymPy; verifier-backed | `math.solve`, `data.generate_traces` | CPU-heavy | python pkgs | yes (CPU jobs) |
| `autokernel` (+`-q4`) | Autonomous Triton kernel optimizer | `gpu.optimize_kernel` | GPU exclusive, long | `orchestrate.py` | yes (batch) |
| `archi-lab` | SigLIP2 architecture-image judge | `vision.score_aesthetic` | GPU small | `src/` | needs server |
| `img2threejs` | Image → Three.js code | `code.image2three` | LLM only | SKILL.md | yes |
| `code-painter` | Image → p5.brush JS via vision-model loop | `image.paint_code` | vision LLM | node | yes |
| `type-lab`, `kinetic-type-lab` | Kinetic typography labs | `render.kinetic_type` | CPU/browser | `serve.sh` | needs headless render |
| `shader-lab`, `shader-catalogue` | TSL shader runtime + GLSL catalogue | `render.shader` | GPU browser | Next app | needs server |
| `twitter-cli` | X posting via twikit | `social.post` | CPU | `bin/` | yes |
| `twitter-scraper` | Dockerized scraper | `social.scrape` | CPU | compose :8765 | needs server |
| `camofox-browser` | Anti-detection browser server | `browser.fetch` | CPU/RAM | **running :9377** | **yes** |
| `scrolller-download` | Media scraper + Flask UI | `media.scrape` | CPU | `app.py` | yes |
| `screenshot2html` | VLM finetune screenshot→HTML | `vision.screenshot2html` | GPU | scripts | needs server |
| `footydata` | StatsBomb → parquet/DuckDB | `data.query_football` | CPU + Storage | scripts | yes |
| `GNM`/`gnm-lab` | Parametric 3D head fitting (`fit_server.py`) | `3d.fit_head` | GPU small | `fit_server.py` | yes |
| `Screening` | Go server → Android TV dashboard | `display.tv_dashboard` | CPU | **running :9900** | **yes** |
| `RichieBot-extension-1` | Memorial Telegram bot; voice runtime | `chat.persona`, `voice.duplex` | GPU small | **running :8081** | **yes** |
| `Richiebot-m7` | Archive OCR/transcription → cited advisor | `archive.answer_cited`, `doc.ocr` | GPU/CPU | `scripts/` | needs server |
| `glyph` | Token-efficient serialization for agents | `encode.glyph` | CPU | Go/TS lib | library |
| `printprogram` | Rust print/template render | `render.print_template` | CPU | `justfile` | needs server |
| `svg-os-brave` | Rust→WASM SVG engine | `render.svg_batch` | CPU | WASM | needs server |
| `lingo-gtk` | GTK over whisper.cpp base.en | `audio.transcribe` | CPU | whisper.cpp CLI | yes |
| `personaplex` | 7B full-duplex speech-to-speech | `voice.duplex` | GPU ~16 GB | scripts | no (VRAM conflict) |

Groups: vision (sam3, archi-lab, screenshot2html) · video/image gen (ltx-video, ComfyUI, kohya_ss) · avatar/face (LAM, Audio2Face, GNM, diffportrait360) · speech (ng-tts, voice-clone-lab, voice-crucible, personaplex, lingo-gtk, RichieBot) · 3D (instant-ngp, colmap, img2threejs, 3d) · research loops (autokernel, strata×3) · web (camofox, twitter-*, scrolller, footydata) · render (type-lab, shader-lab, printprogram, svg-os-brave, code-painter).

## Table B — What is actually running

| Port | Process | Serves | Fabric adaptation |
|---|---|---|---|
| 8080 | `llama-swap` (systemd user) | OpenAI proxy, swaps GGUF models | **The existing VRAM arbiter** — route `llm.generate` through it |
| 10004 | `llama-server` Qwen3.6-35B-A3B IQ4_XS, `-c 16384`, KV q4_0 | active swapped model, 16.9 GB | `llm.generate {model: qwen3.6, ctx: 16384}` |
| 3333 | control-deck (`next-server`) | deck UI + `/api/tools/catalog` | control plane / tool catalog source |
| 4244 | `agentd` (Go) | run journaling, resume, AG-UI | **closest existing thing to the fabric worker** |
| 4242 | `vectordb` (`~/v/vectordb`) | vector store | `vector.search` |
| 8099 | mini-exa API (vLLM venv) | Exa-shaped `/search` + `/contents`, 2.75 GB VRAM | `search.local` / `rerank` |
| 8084 | `parakeet-server` (nemotron-3.5-asr 0.6b) | streaming ASR, 1.1 GB VRAM | `audio.transcribe` |
| 8094/8095 | voice-agent-linux `agent.py`, 1.07 GB | live voice agent | `voice.duplex` |
| 8000 | chatterbox (`INIT/voice-api`) | TTS / cloning | `tts.speak`, `tts.clone` |
| 8081 | RichieBot voice | persona bot | `chat.persona` |
| 9377 | camofox-browser (systemd user) | anti-detect browser | `browser.fetch` — cleanest wrap |
| 9900 | `screening-server` (Go) | Android TV dashboard over WS | `display.push` |
| 8317 | `cli-proxy-api` | multi-provider proxy | remote `llm.generate` fallback |
| 8792 / 8787 | printer-mcp / vizstream | print + video stream | `print.job`, `video.stream` |
| 9002/8096/4573/5038/5062 | phone-pbx + Asterisk | telephony | `telephony.call` |
| 1234 | ssh tunnel → Mac LM Studio | remote LM Studio | remote worker |

No Docker daemon. No local LM Studio (:1234 is an SSH forward to the Mac). No Ollama server listening (manifests exist). Other user services: `llama-swap`, `camofox-browser`, `cli-proxy-api`, `hermes-gateway`, `mac-bridge`, `hook-tunnel`.

## Local model inventory

**llama-swap** (`~/.config/llama-swap/config.yaml`, `globalTTL: 0`, `startPort: 10001`; gpu_flags `-ngl 99 -c 262144 -fa on` KV q4_0; models never concurrent; evict costs q36=40, L=60):

| Name | Aliases | Model | ctx | Size |
|---|---|---|---|---|
| `nanbeige` | nanbeige4.2, richie | Nanbeige4.2-3B Q8_0 | 65536 | 4.2 GB |
| `qwen3.5-9b` | qwen3.5, default, fast, vision | Qwen3.5-9B Q4_K_M + mmproj | 262144 | 5.5 GB |
| `qwen3.5-35b` | qwen35b, big, coder | Qwen3.5-35B-A3B UD-Q4_K_XL | 49152 | 20 GB |
| `qwen3.6` | qwen36b | Qwen3.6-35B-A3B UD-IQ4_XS | 16384 | 17 GB |

On disk (external Storage): Qwen3.6-27B, Qwen2.5 1.5B/3B/7B, Qwen3-8B, Llama-3.2-1B, Rocinante-12B, gemma-4-26B-A4B, gemma-4-e4b.

**ComfyUI** `/home/omen/ai/ComfyUI` — nodes: controlnet_aux, GGUF, Impact-Pack, IPAdapter_plus, Manager, nunchaku. Models: `sd_xl_turbo`, `ace_step`, `flux-2-klein-4b-Q8_0`, `qwen-image-edit-2511-Q4_K_M`, `z_image_turbo_bf16`. Second ComfyUI in `Project/ltx-video` with ltx-2.3-22b (15.1 GB) and distilled (16.7 GB).

**Ollama**: manifests only — qwen2.5, qwen2.5vl, qwen3.5, nomic-embed-text, mxbai-embed-large, snowflake-arctic-embed2.

**ASR**: nemotron-3.5-asr-streaming-0.6b (parakeet.cpp), whisper.cpp base.en.

## MCP servers & skills
MCP: control-deck, glyphs-mcp, firetv, vizvim, printer, deepwiki, claude.ai Gmail/Calendar/Drive/PDF, paperclip.
Skills: benchmark-gpu, cinema-grade, connect, control-deck, cuda-optimization, debug-gpu, docs-of-doctrine, extract-learnings, find-unknowns, frontend-design, grill-me, mcp-builder, medialab, open-pencil, overnight-optimize, planning-with-files, pretext, remotion-best-practices, skill-creator, taste-skill, technical-explainer, ui-ux-pro-max, ux-behavior-engine, velvetmd, wayfinder, workflow-orchestration.

## ~/Documents/INIT
`AI_CATALOGUE.md`, `start-services.sh` · `ai_tools/` — `voice_agent.py`, `coqui_tts.py`, `ollama_vision.py`, `yolo_sam_segment.py`, `tts_unified.py`, `browser-harness`, `firetv-mcp`, `vizvim-mcp`, `kold-subs` · `control-deck` (:3333), `control-deck-image`, `control-deck-ux` · `voice-api` (chatterbox :8000) · `models/` · `tabbyAPI`, `dograh`, `codex-desktop-linux`, `microblocks-web`.

~ notables: `ai/ComfyUI`, `llama.cpp` + `llama.cpp-nanbeige`, `bin/llama-swap`, `v/vectordb`, `camoufox`, `printer-mcp`, `cv-arsenal`, `realtime_voice_agent`, `UE_5.6.1`, `Unity`, `go`/`gopath`, `VMs`.

## The 5 cheapest capabilities to wrap first

1. **`llm.generate` → llama-swap :8080.** OpenAI-shaped, already the VRAM arbiter; resource model reads straight out of `config.yaml`.
2. **`browser.fetch` → camofox-browser :9377.** systemd user service with HTTP API, no GPU.
3. **`audio.transcribe` → parakeet-server :8084.** Resident, stable; `voice-crucible` already measures it.
4. **`tts.speak` / `tts.clone` → voice-api :8000 (chatterbox)** with `coqui_tts.py` as second backend — proves capability-over-two-backends on day one.
5. **`vector.search` + `search.local` → vectordb :4242 and mini-exa :8099.**

Not first: ltx-video and sam3 — need 15–17 GB VRAM that isn't free; they are the test case for eviction and `resources.vram` admission, not the first worker.
