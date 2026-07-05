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
flowchart LR
  RTSP[RTSP source] --> Capture

  subgraph processes [Worker processes]
    Capture[CaptureProcess]
    Motion[MotionDetector]
    Detector[ObjectDetector]
  end

  subgraph memory [Local memory]
    SHM[(Shared memory slots)]
    PreviewQ[(preview_queue)]
  end

  subgraph redis [Redis Streams]
    MQ[motion_detection_*]
    DQ[object_detection_*]
    PQ[player_*]
  end

  subgraph main [Main process]
    Player[Player thread]
    JSMpeg[JSMpeg encoder]
    Hub[JsmpegBroadcastHub]
    API[FastAPI]
    UI[Static server :8080]
  end

  Capture --> SHM
  Capture --> PreviewQ
  Capture -->|FrameAddress| MQ
  MQ --> Motion
  Motion -->|reads SHM| SHM
  Motion -->|FrameAddress| DQ
  DQ --> Detector
  Detector -->|reads SHM| SHM
  Detector -->|DetectionResult| PQ
  PQ --> Player
  Player -->|JSON| API
  PreviewQ --> JSMpeg
  JSMpeg --> Hub
  Hub --> API
  Hub --> WS8082[WS :8082]
  API --> Browser[Browser]
  UI --> Browser
```

---

## Pipeline flow

```
RTSP
  └─► CaptureProcess          (1× ffmpeg, raw RGB frames)
        ├─► FrameBufferManager  (SHM round-robin write)
        ├─► preview_queue       (copy of raw bytes for live view)
        └─► motion_detection_{camera}   (Redis Stream: FrameAddress)

MotionDetector
  ├─► reads pixels from SHM via FrameAddress
  ├─► drops static frames
  └─► object_detection_{camera}         (Redis Stream: FrameAddress)

ObjectDetector  (mock)
  ├─► reads pixels from SHM
  └─► player_{camera}                   (Redis Stream: DetectionResult)

Player
  └─► fans out JSON to /ws/detections WebSocket clients

JsmpegCamera
  ├─► FeedThread reads preview_queue
  ├─► PipeMpegConverter (ffmpeg stdin: rgb24 → stdout: mpegts)
  └─► JsmpegBroadcastHub → WebSocket clients
```

Each stage only receives **addresses** (timestamp, frame id, SHM slot name, dimensions) through Redis. The actual pixel data never crosses process boundaries except through shared memory (and the small preview queue for live video).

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

Instead, capture pushes a copy of each raw frame into a bounded `multiprocessing.Queue`, and `PipeMpegConverter` encodes from a stdin pipe. Same approach used by mature NVR output paths: encode from captured frames, not from a duplicate stream pull.

### 6. JSMpeg broadcast hub

`JsmpegBroadcastHub` uses thread-safe `queue.Queue` subscribers so MPEG-TS chunks fan out to:

- FastAPI WebSocket clients at `/live/jsmpeg/{camera}`
- The optional standalone server on port 8082

The hub decouples the ffmpeg broadcast thread from any specific WebSocket implementation and supports multiple viewers without re-encoding.

### 7. JSMpeg proxied through the API port

The browser connects to `ws://127.0.0.1:8000/live/jsmpeg/test`, not a separate port. This mirrors the production pattern where a reverse proxy forwards `/live/jsmpeg/` to an internal WebSocket server — one origin for the UI, fewer cross-port issues.

### 8. Non-blocking ffmpeg I/O for clean shutdown

`StreamReader.read_frame()` and `PipeMpegConverter.read()` use `select()` with a short timeout so worker loops can check `stop_event` instead of blocking forever on ffmpeg stdout. ffmpeg processes are terminated with a 2-second grace period before `kill()`.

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
| `capture_process.py` | RTSP capture, SHM write, queue publish, preview fan-out |
| `detectors/motion.py` | Frame differencing gate; drops static frames |
| `detectors/object.py` | Mock detector; publishes `DetectionResult` |
| `pipeline.py` | `build_pipeline()` — wires all workers and resources |
| `player/live.py` | Consumes detection queue; async fan-out to WebSocket subscribers |
| `player/jsmpeg/camera.py` | `PipeMpegConverter`, feed/broadcast threads |
| `player/jsmpeg/hub.py` | Thread-safe MPEG-TS fan-out hub |
| `player/jsmpeg/server.py` | Optional standalone WebSocket server on :8082 |
| `api.py` | FastAPI — `/health`, `/metrics`, detections WS, JSMpeg WS |
| `player/static_server.py` | Serves `client/` and writes runtime `config.js` |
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
| `target_fps` | 10 | Capture rate and JSMpeg input rate |
| `shm_slot_count` | 20 | SHM circular buffer depth |
| `motion_threshold` | 5.0 | Mean pixel diff for motion gate |
| `jsmpeg_quality` | 8 | ffmpeg mpeg1video `-q` value |

Queue names follow `{stage}_{camera_name}` (e.g. `motion_detection_test`).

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
├── player/                  # Output / playback
│   ├── live.py              # Detection WebSocket fan-out (Player)
│   ├── static_server.py     # Browser UI on :8080
│   └── jsmpeg/              # Live video transcoding + WebSocket
│       ├── camera.py        # PipeMpegConverter, JsmpegCamera
│       ├── hub.py           # JsmpegBroadcastHub
│       └── server.py        # Optional standalone WS on :8082
├── config.py
├── pipeline.py              # build_pipeline() wiring / DI
├── capture_process.py
├── stream_reader.py
├── api.py
├── metrics.py
├── run_server.py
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
