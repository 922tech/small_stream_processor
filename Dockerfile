FROM python:3.13.0-bookworm

ARG TARGETARCH
ARG S6_OVERLAY_VERSION=3.2.1.0
ARG MEDIAMTX_VERSION=1.19.2

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    S6_CMD_WAIT_FOR_SERVICES_MAXTIME=0 \
    S6_VERBOSITY=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        ffmpeg \
        netcat-openbsd \
        wget \
        xz-utils \
    && rm -rf /var/lib/apt/lists/*

RUN case "${TARGETARCH}" in \
        amd64) S6_ARCH=x86_64; MTX_ARCH=amd64 ;; \
        arm64) S6_ARCH=aarch64; MTX_ARCH=arm64 ;; \
        *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
    && wget -qO- "https://github.com/just-containers/s6-overlay/releases/download/v${S6_OVERLAY_VERSION}/s6-overlay-noarch.tar.xz" \
        | tar -C / -Jxpf - \
    && wget -qO- "https://github.com/just-containers/s6-overlay/releases/download/v${S6_OVERLAY_VERSION}/s6-overlay-${S6_ARCH}.tar.xz" \
        | tar -C / -Jxpf - \
    && wget -qO /tmp/mediamtx.tar.gz \
        "https://github.com/bluenviron/mediamtx/releases/download/v${MEDIAMTX_VERSION}/mediamtx_v${MEDIAMTX_VERSION}_linux_${MTX_ARCH}.tar.gz" \
    && tar -xzf /tmp/mediamtx.tar.gz -C /usr/local/bin mediamtx \
    && rm /tmp/mediamtx.tar.gz \
    && chmod +x /usr/local/bin/mediamtx

WORKDIR /app

COPY requirements.txt ./small_stream_processor/requirements.txt
RUN pip install --no-cache-dir -r ./small_stream_processor/requirements.txt

COPY . ./small_stream_processor/

COPY mediamtx.yml /etc/mediamtx/mediamtx.yml

COPY docker/s6-overlay/ /etc/s6-overlay/
RUN chmod +x /etc/s6-overlay/s6-rc.d/*/run

EXPOSE 8080 8000 8554

ENTRYPOINT ["/init"]
