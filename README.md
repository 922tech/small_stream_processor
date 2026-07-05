# Small Stream Processor

A multi-process video pipeline that reads an RTSP stream, gates frames with motion detection, runs a mock object detector, and serves live video plus detection events to a browser.

The design follows patterns common in production video systems: **one RTSP reader**, **shared memory for pixels**, **Redis Streams for lightweight metadata**, **dependency injection for wiring**, and **class-based components with clear ownership**.

---

## Quick start

### Prerequisites

- Python 3.11+
- Redis (default: `redis://:infini_rag_flow@localhost:6379/0`)
- ffmpeg
- An RTSP source (default: `rtsp://localhost:8554/test`)

### Install

```bash
pip install -r requirements.txt
```

### Run (full stack: pipeline + API + UI + live video)

```bash
python -m small_stream_processor.run_server
```

| URL | Purpose |
|-----|---------|
| http://localhost:8080 | Browser UI (JSMpeg video + detection list) |
| http://localhost:8000/health | Health check |
| http://localhost:8000/metrics | Prometheus metrics |
| ws://127.0.0.1:8000/ws/detections | Detection JSON stream |
| ws://127.0.0.1:8000/live/jsmpeg/test | Live MPEG-TS for JSMpeg |
| ws://127.0.0.1:8082/test | Optional direct JSMpeg WebSocket (debug) |

### Run (pipeline only, no HTTP)

```bash
python -m small_stream_processor.run_pipeline
```

### Tests

```bash
python -m unittest discover -s small_stream_processor/tests -v
```

---

## Architecture overview

```mermaid
flowchart TB
  subgraph rtsp [Input]
    RTSP[RTSP source]
  end

  subgraph proc [Worker processes]
    Capture[CaptureProcess]
    Motion[MotionDetector]
    Detector[ObjectDetector]
  end

  subgraph shm [Shared memory]
    SHM[(FrameBufferManager slots)]
  end

  subgraph redis [Redis Streams — FrameQueue]
    MQ[motion_detection_*]
    DQ[object_detection_*]
    DRQ[detection_results_*]
    PVQ[preview_*]
  end

  subgraph main [Main process — Supervisor]
    Broadcaster[DetectionBroadcaster]
    JCam[JsmpegCamera]
    Hub[JsmpegBroadcastHub]
    API[ApiServer / FastAPI]
    Static[StaticServer :8080]
    JWS[JsmpegWebSocketServer :8082]
  end

  RTSP --> Capture
  Capture --> SHM
  Capture -->|FrameAddress| MQ
  Capture -->|FrameAddress| PVQ
  MQ --> Motion
  Motion -->|read slot| SHM
  Motion -->|FrameAddress| DQ
  DQ --> Detector
  Detector -->|read slot| SHM
  Detector -->|DetectionResult JSON| DRQ
  DRQ --> Broadcaster
  Broadcaster -->|JSON| API
  PVQ --> JCam
  JCam -->|read slot| SHM
  JCam -->|MPEG-TS bytes| Hub
  Hub --> API
  Hub --> JWS
  API --> Browser[Browser]
  Static --> Browser
```

---

## Class hierarchy

The codebase is organized in layers. **Infrastructure** types hold data and connections. **Workers** are `multiprocessing.Process` subclasses that run in child processes. **Output** types run in the main process as threads or asyncio tasks. **`Supervisor`** (`run_server.py`) constructs everything and owns the lifecycle.

```
StreamConfig                          # config.py — all defaults and queue name helpers

frame/
├── FrameAddress                      # dataclass — metadata for one frame in SHM
├── FrameQueue                        # Redis Streams wrapper (put/get/get_latest)
└── FrameBufferManager                # SHM slot pool, round-robin write_frame()

stream_reader.py
└── StreamReader                      # ffmpeg RTSP → raw RGB bytes (used by capture)

capture_process.py
└── CaptureProcess(Process)           # writes SHM, publishes FrameAddress to queues

detectors/
├── MotionDetector(Process)           # frame-diff gate; forwards or drops frames
└── ObjectDetector(Process)           # mock inference
    ├── BoundingBox                   # dataclass
    └── DetectionResult               # dataclass → JSON on detection_results queue

pipeline.py
├── PipelineResources                 # dataclass — all wired workers + queues
└── build_pipeline()                  # factory / dependency injection

player/
├── DetectionBroadcaster              # thread: Redis → asyncio fan-out (NOT video)
├── StaticServer                      # HTTP :8080, serves client/, writes config.js
└── jsmpeg/
    ├── PipeMpegConverter             # ffmpeg pipe: rgb24 stdin → mpegts stdout
    ├── PreviewFeedThread(Thread)     # FrameQueue → SHM read → encoder @ 25 fps
    ├── MpegPublishThread(Thread)     # encoder stdout → JsmpegBroadcastHub
    ├── JsmpegCamera                  # owns converter + feed + publish threads
    ├── JsmpegBroadcastHub            # thread-safe MPEG-TS fan-out to WS clients
    └── JsmpegWebSocketServer         # optional standalone WS on :8082

api.py
└── ApiServer                         # FastAPI routes + static mount on :8000

metrics.py
└── StreamMetrics                     # Prometheus registry

process_utils.py                      # parent-death signals, subprocess cleanup

run_server.py
└── Supervisor                        # wires pipeline + output + uvicorn; start/stop
```

### Ownership and process boundaries

| Class | Runs in | Owns / drives |
|-------|---------|----------------|
| `CaptureProcess` | child process | `StreamReader` (capture ffmpeg), writes `FrameBufferManager` |
| `MotionDetector` | child process | reads SHM via `FrameAddress`, no ffmpeg |
| `ObjectDetector` | child process | reads SHM via `FrameAddress`, publishes JSON |
| `DetectionBroadcaster` | main process (thread) | consumes `detection_results_*` Redis stream |
| `JsmpegCamera` | main process (threads) | preview queue → pipe encoder ffmpeg |
| `JsmpegBroadcastHub` | main process | fan-out buffer between encoder and WebSockets |
| `ApiServer` | main process (asyncio) | HTTP + WebSocket endpoints |
| `Supervisor` | main process | all of the above, worker join/terminate on shutdown |

Workers are **`daemon=True`** processes. On Linux they also register **`PR_SET_PDEATHSIG`** so they receive SIGTERM if the parent exits unexpectedly. ffmpeg children use the same parent-death hook and no longer call `start_new_session=True`, so they do not detach into orphan sessions.

---

## Data flow

### Message types at each stage

| Stage | Queue / channel | Payload type | Size |
|-------|-----------------|--------------|------|
| Capture → motion | `motion_detection_{camera}` | `FrameAddress` | ~100 B |
| Capture → preview | `preview_{camera}` | `FrameAddress` | ~100 B |
| Motion → detector | `object_detection_{camera}` | `FrameAddress` | ~100 B |
| Detector → browser path | `detection_results_{camera}` | `DetectionResult` as JSON dict | ~1 KB |
| Preview → JSMpeg | (same Redis stream) | `FrameAddress` → pixels read from SHM | pixels in SHM only |
| JSMpeg → browser | WebSocket | MPEG-TS binary chunks | ~KB per chunk |

**Rule:** Redis carries **addresses and JSON only**. Pixel data lives in **shared memory** and is read by slot name from the address.

### FrameAddress (the envelope)

Produced by `CaptureProcess` for every captured frame:

```python
FrameAddress(
    timestamp, frame_id, camera_name,
    shm_slot,      # e.g. "test_frame3"
    width, height, channels
)
```

Consumers (`MotionDetector`, `ObjectDetector`, `PreviewFeedThread`) call `frame_buffer.read_slot(address.shm_slot)` to get a numpy view, then `release_slot()` when done (motion releases on drop; detector releases after inference).

### Detection path (metadata only through Redis)

```
RTSP
  └─► StreamReader.read_frame()           raw RGB bytes
        └─► FrameBufferManager.write_frame()  → shm_slot name
              └─► FrameAddress
                    ├─► motion_detection_{camera}     (FrameQueue.put)
                    └─► preview_{camera}              (FrameQueue.put)

MotionDetector
  └─► input:  motion_detection_{camera}     (FrameQueue.get)
  └─► read SHM, compare to previous sample
  └─► if motion: object_detection_{camera}  (FrameQueue.put same FrameAddress)
  └─► if static: release_slot, drop

ObjectDetector
  └─► input:  object_detection_{camera}
  └─► read SHM, run mock detect()
  └─► output: detection_results_{camera}    (FrameQueue.put_data JSON)

DetectionBroadcaster  (main process thread)
  └─► input:  detection_results_{camera}    (FrameQueue.get_data)
  └─► async fan-out to /ws/detections WebSocket subscribers
```

### Live video path (preview uses same FrameQueue + SHM)

There is **one** RTSP ffmpeg (inside `CaptureProcess`). Browser video is **not** a second RTSP pull.

```
CaptureProcess
  └─► preview_{camera}   FrameAddress (max_len=2 in Redis)

JsmpegCamera / PreviewFeedThread
  └─► preview_{camera}   FrameQueue.get_latest_frame()
  └─► frame_buffer.read_slot() → bytes
  └─► PipeMpegConverter.write()     rgb24 @ 25 fps (repeats last frame to pace)
  └─► PipeMpegConverter.read()      mpegts chunks

MpegPublishThread
  └─► JsmpegBroadcastHub.publish(chunk)

JsmpegBroadcastHub
  └─► async/stream per WebSocket client
        ├─► ApiServer  /live/jsmpeg/{camera}   (port 8000)
        └─► JsmpegWebSocketServer /{camera}    (port 8082, optional)
```

### Wiring (`build_pipeline` → `Supervisor`)

```python
# pipeline.py — creates shared resources once
frame_buffer = FrameBufferManager(...)
motion_queue, detection_queue, detection_results_queue, preview_queue = FrameQueue(...)

capture  = CaptureProcess(stream_reader, frame_buffer, motion_queue, preview_queue=...)
motion   = MotionDetector(frame_buffer, motion_queue, detection_queue)
detector = ObjectDetector(frame_buffer, detection_queue, detection_results_queue)

# run_server.py — main-process output
detection_broadcaster = DetectionBroadcaster(detection_results_queue, ...)
jsmpeg_camera = JsmpegCamera(config, preview_queue, frame_buffer, hub, ...)
api = ApiServer(detection_broadcaster, jsmpeg_hub=hub, ...)
```

Nothing inside a worker constructs its own Redis client or SHM region — everything is injected at the wiring layer.

### Startup and shutdown order (`Supervisor.run`)

**Startup**

1. Bind network: `JsmpegWebSocketServer` (:8082) → `StaticServer` (:8080)
2. Start workers: capture, motion, detector, `JsmpegCamera` threads
3. Start uvicorn / `ApiServer` (:8000)

**Shutdown** (Ctrl+C / SIGTERM)

1. Signal handler closes live streams (`DetectionBroadcaster.stop`, `JsmpegBroadcastHub.close`) so WebSocket handlers unblock
2. Uvicorn lifespan stops queue monitor, calls `Supervisor.stop()`
3. `stop_event` set → workers exit loops → ffmpeg stopped → processes terminated/killed
4. SHM slots unlinked

---

## Pipeline flow (compact)

```
RTSP
  └─► CaptureProcess          (1× ffmpeg, raw RGB)
        ├─► FrameBufferManager  (SHM round-robin)
        ├─► preview_{camera}    (FrameAddress — live view)
        └─► motion_detection_{camera}   (FrameAddress)

MotionDetector
  ├─► reads SHM via FrameAddress
  ├─► drops static frames
  └─► object_detection_{camera}         (FrameAddress)

ObjectDetector
  ├─► reads SHM
  └─► detection_results_{camera}        (DetectionResult JSON)

DetectionBroadcaster
  └─► fans out JSON to /ws/detections

JsmpegCamera
  ├─► PreviewFeedThread reads preview_{camera} + SHM
  ├─► PipeMpegConverter (ffmpeg rgb24 → mpegts)
  ├─► MpegPublishThread → JsmpegBroadcastHub
  └─► WebSocket clients (API :8000 and optional :8082)
```

---

## Design decisions

### 1. Pixels in SHM, metadata in Redis

Queues carry a small `FrameAddress` dataclass (~100 bytes), not multi-megabyte frames. Workers attach to the same pre-allocated SHM slots and read pixels in place. This keeps Redis fast and bounded while avoiding repeated copies between processes.

### 2. Dependency injection at the wiring layer

`build_pipeline()` creates every queue, buffer, and reader, then injects them into worker constructors. Processes never open their own Redis connections or SHM regions internally — they only use what they are given. That makes the graph explicit, testable, and easy to rewire.

### 3. Round-robin shared memory

`FrameBufferManager.write_frame()` owns slot selection. Capture does not track indices. Slots wrap at `slot_count`, and consumers read by name from the address they received. This is a simple circular buffer without a central allocator.

### 4. Motion gating before detection

Static scenes produce no detection traffic. Only frames that exceed a pixel-difference threshold are forwarded. In a typical indoor scene this cuts detector load by 80–90% while preserving responsiveness to movement.

### 5. Single RTSP connection

Only **one** ffmpeg process reads RTSP (inside `CaptureProcess`). Live browser video is **not** a second RTSP transcode — that pattern fails on many RTSP servers (including MediaMTX) when multiple transcoders subscribe simultaneously.

Instead, capture publishes a `FrameAddress` to `preview_{camera}` (same Redis + SHM pattern as the rest of the pipeline). `PreviewFeedThread` reads the latest address, copies pixels from SHM, and feeds `PipeMpegConverter` over a stdin pipe. Same approach used by mature NVR output paths: encode from captured frames, not from a duplicate stream pull.

### 6. JSMpeg broadcast hub

`JsmpegBroadcastHub` uses thread-safe `queue.Queue` subscribers so MPEG-TS chunks fan out to:

- FastAPI WebSocket clients at `/live/jsmpeg/{camera}`
- The optional standalone server on port 8082

The hub decouples the ffmpeg broadcast thread from any specific WebSocket implementation and supports multiple viewers without re-encoding.

### 7. JSMpeg proxied through the API port

The browser connects to `ws://127.0.0.1:8000/live/jsmpeg/test`, not a separate port. This mirrors the production pattern where a reverse proxy forwards `/live/jsmpeg/` to an internal WebSocket server — one origin for the UI, fewer cross-port issues.

### 8. Process and subprocess lifecycle

`process_utils.py` centralizes cleanup:

- **`bootstrap_worker_process`** — Linux `PR_SET_PDEATHSIG` + SIGTERM handler sets `stop_event`
- **`popen_child_process`** — ffmpeg inherits parent-death signal (no `start_new_session`)
- **`terminate_subprocess` / `stop_processes`** — terminate → wait → kill

`StreamReader` and `PipeMpegConverter` use `select()` with a short timeout so loops can check `stop_event` instead of blocking forever on ffmpeg stdout.

On shutdown, live WebSocket handlers are unblocked first (`DetectionBroadcaster` and `JsmpegBroadcastHub` send sentinel values), then workers and ffmpeg are stopped.

### 9. Pickle-safe multiprocessing objects

`FrameQueue` and `FrameBufferManager` implement `__getstate__` / `__setstate__` so they survive `spawn` pickling when passed into child processes. Redis clients and SHM handles are recreated on unpickle.

### 10. Schemas live with their owner

There is no separate `schemas/` package. `FrameAddress` lives in `frame/queue.py`, `DetectionResult` / `BoundingBox` in `detectors/object.py`, and `StreamConfig` in `config.py`. Each dataclass sits next to the class that produces or consumes it.

---

## Component map

| Module | Responsibility |
|--------|----------------|
| `config.py` | `StreamConfig` — URLs, dimensions, queue name helpers, port settings |
| `frame/queue.py` | `FrameAddress`, `FrameQueue` (Redis Streams put/get) |
| `frame/buffer.py` | `FrameBufferManager` — SHM slot pool, round-robin writes |
| `stream_reader.py` | RTSP → raw RGB via ffmpeg |
| `capture_process.py` | `CaptureProcess` — RTSP capture, SHM write, queue publish |
| `detectors/motion.py` | `MotionDetector` — frame differencing gate |
| `detectors/object.py` | `ObjectDetector`, `DetectionResult`, `BoundingBox` |
| `pipeline.py` | `PipelineResources`, `build_pipeline()` — DI wiring |
| `player/detection_broadcaster.py` | Redis detection results → WebSocket JSON fan-out |
| `player/jsmpeg/camera.py` | `JsmpegCamera`, `PipeMpegConverter`, feed/publish threads |
| `player/jsmpeg/hub.py` | `JsmpegBroadcastHub` — MPEG-TS fan-out |
| `player/jsmpeg/server.py` | Optional standalone WebSocket server on :8082 |
| `player/static_server.py` | Serves `client/` and writes runtime `config.js` |
| `process_utils.py` | Parent-death signals, subprocess/worker cleanup |
| `api.py` | `ApiServer` — `/health`, `/metrics`, WebSockets, static mount |
| `run_server.py` | `Supervisor` — orchestrates workers, API, UI, JSMpeg |
| `run_pipeline.py` | CLI-only pipeline without HTTP |
| `metrics.py` | Prometheus counters/gauges |

---

## Entry points

| Command | What it runs |
|---------|--------------|
| `python -m small_stream_processor.run_server` | Full stack: capture + motion + detector + API + static UI + JSMpeg |
| `python -m small_stream_processor.run_pipeline` | Pipeline workers only; prints detections to stdout |
| `python -m small_stream_processor.run_capture` | Capture process in isolation (debug) |

---

## Configuration

All defaults are in `StreamConfig` (`config.py`). Important fields:

| Field | Default | Notes |
|-------|---------|-------|
| `rtsp_url` | `rtsp://localhost:8554/test` | Single RTSP source |
| `redis_url` | `redis://:infini_rag_flow@localhost:6379/0` | Redis Streams backend |
| `frame_width` / `frame_height` | 640 × 480 | Capture and encode size |
| `target_fps` | 10 | RTSP capture rate |
| `jsmpeg_output_fps` | 25 | Live encoder output (MPEG-1 requires ~25 fps) |
| `shm_slot_count` | 20 | SHM circular buffer depth |
| `motion_threshold` | 2.5 | Mean pixel diff for motion gate (lower = more sensitive) |
| `jsmpeg_quality` | 8 | ffmpeg mpeg1video `-q` value |

Queue names follow `{stage}_{camera_name}`:

| Helper on `StreamConfig` | Redis stream name (default camera) |
|--------------------------|-------------------------------------|
| `motion_queue` | `motion_detection_test` |
| `detection_queue` | `object_detection_test` |
| `detection_results_queue` | `detection_results_test` |
| `preview_queue` | `preview_test` |

---

## Browser client

The UI in `client/` uses:

- **JSMpeg** (`JSMpeg.min.js`, vendored `jsmpeg-player`) for live video over WebSocket
- **Native WebSocket** for detection JSON at `/ws/detections`
- **`config.js`** generated at startup with API and JSMpeg URLs

Video connects to the API WebSocket path (`/live/jsmpeg/test`), not directly to port 8082.

---

## Observability

- **`GET /health`** — worker process liveness (capture, motion, detector)
- **`GET /metrics`** — Prometheus text format:
  - `frames_processed_total`
  - `queue_depth{queue=...}`
  - `inference_latency_seconds`

Queue depths are sampled every 2 seconds from a background asyncio task (Redis calls run in a thread pool to avoid blocking the event loop).

---

## Project layout

```
small_stream_processor/
├── client/                  # Static HTML + JSMpeg player
├── tests/
├── frame/                   # Frame metadata queue + shared memory
│   ├── queue.py             # FrameAddress, FrameQueue (Redis Streams)
│   └── buffer.py            # FrameBufferManager (SHM round-robin)
├── detectors/               # Processing stages
│   ├── motion.py            # MotionDetector
│   └── object.py            # ObjectDetector, DetectionResult, BoundingBox
├── player/                  # Browser output (main process)
│   ├── detection_broadcaster.py   # Detection JSON → WebSocket
│   ├── static_server.py           # Browser UI on :8080
│   └── jsmpeg/
│       ├── camera.py              # PipeMpegConverter, JsmpegCamera
│       ├── hub.py                 # JsmpegBroadcastHub
│       └── server.py              # Optional standalone WS on :8082
├── process_utils.py         # Subprocess/worker lifecycle helpers
├── config.py
├── pipeline.py              # build_pipeline() wiring / DI
├── capture_process.py
├── stream_reader.py
├── api.py
├── metrics.py
├── run_server.py            # Supervisor
├── run_pipeline.py
└── requirements.txt
```

---

## What this project demonstrates

- Multi-process video pipelines with explicit resource wiring
- Zero-copy-style frame passing via shared memory
- Lightweight inter-process messaging with Redis Streams
- Motion-based load shedding before inference
- Live browser video without duplicating RTSP connections
- Graceful shutdown across ffmpeg subprocesses and worker processes
- Separation of concerns: each class owns one job and receives its dependencies

This is intentionally small enough to read in an afternoon, but structured the way a real streaming system would be — with clear boundaries, injectable dependencies, and production-minded tradeoffs around memory, I/O, and shutdown.
