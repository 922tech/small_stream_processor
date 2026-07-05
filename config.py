from dataclasses import dataclass


@dataclass
class StreamConfig:
    camera_name: str = "test"
    rtsp_url: str = "rtsp://localhost:8554/test"
    redis_url: str = "redis://:infini_rag_flow@localhost:6379/0"
    frame_width: int = 640
    frame_height: int = 480
    target_fps: int = 10
    shm_slot_count: int = 20
    channels: int = 3
    motion_threshold: float = 5.0
    jsmpeg_quality: int = 8
    jsmpeg_output_fps: int = 25
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    static_host: str = "0.0.0.0"
    static_port: int = 8080
    jsmpeg_host: str = "0.0.0.0"
    jsmpeg_port: int = 8082

    @property
    def api_client_host(self) -> str:
        if self.api_host in ("0.0.0.0", "::"):
            return "127.0.0.1"
        return self.api_host

    @property
    def jsmpeg_client_host(self) -> str:
        if self.jsmpeg_host in ("0.0.0.0", "::"):
            return "127.0.0.1"
        return self.jsmpeg_host

    @property
    def jsmpeg_ws_url(self) -> str:
        return (
            f"ws://{self.api_client_host}:{self.api_port}"
            f"/live/jsmpeg/{self.camera_name}"
        )

    @property
    def frame_size_bytes(self) -> int:
        return self.frame_width * self.frame_height * self.channels

    @property
    def motion_queue(self) -> str:
        return f"motion_detection_{self.camera_name}"

    @property
    def detection_queue(self) -> str:
        return f"object_detection_{self.camera_name}"

    @property
    def detection_results_queue(self) -> str:
        return f"detection_results_{self.camera_name}"

    @property
    def preview_queue(self) -> str:
        return f"preview_{self.camera_name}"
