# syntax=docker/dockerfile:1
#
# Single-stage image for the Michigan Legislature pipeline.
#
# Base: python:3.12-slim
#   - Debian slim, ~80 MB before deps. Compatible with the binary
#     wheels we depend on (lxml, etc.). Alpine would be smaller but
#     uses musl libc, which forces source compiles for several deps —
#     net negative for build time, image size, and reliability.
#
# System dep: ffmpeg
#   - Required by src/audio.py for audio extraction + segmentation.
#     This is the whole reason Docker exists for this project: ffmpeg
#     is a system binary every contributor would otherwise install
#     separately. Baking it in eliminates the "works on my machine"
#     class of bugs around audio processing.
#
# Runtime user: non-root
#   - Container runs as `pipeline:pipeline`. Defense-in-depth — a
#     scraper bug or vendor exploit can't `rm -rf /` inside the image.
#
# Volumes: /app/data is the only stateful path. Mount it from the host
# so the SQLite DB, downloads, and transcripts survive container
# restarts and image rebuilds.

FROM python:3.12-slim AS base

# Don't write .pyc files inside the container; flush prints immediately
# so `docker logs` reflects current state without buffer delay.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    # Tell requests/httpx to use the OS CA bundle (kept fresh by the
    # ca-certificates apt package), not pip's bundled certifi. Some
    # state-government TLS chains (e.g. house.mi.gov) chain through CAs
    # that are in the Mozilla bundle but not in the certifi snapshot a
    # given Python install was packaged with — confirmed live during
    # demo. Routing through the OS bundle avoids that mismatch class.
    REQUESTS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt

# System packages. ffmpeg is the only real dependency; ca-certificates
# matters because we just spent time getting TLS right on Windows and
# we don't want this image to repeat the lesson.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        ffmpeg \
        ca-certificates \
        curl \
 && rm -rf /var/lib/apt/lists/*

# --- Vendor-misconfigured TLS workaround ---
# `house.mi.gov` serves its leaf cert WITHOUT the intermediate
# (DigiCert Global G2 TLS RSA SHA256 2020 CA1). Browsers paper over
# this via AIA fetching; Python's stdlib `ssl` does not. We bundle
# the intermediate explicitly so chain verification succeeds.
#
# When onboarding a new state, if the same class of bug appears,
# add that intermediate here. This is a workaround for vendor bugs,
# not an architectural pattern we want to scale beyond a small list.
RUN curl -fsSL -o /usr/local/share/ca-certificates/DigiCertGlobalG2TLSRSASHA2562020CA1.crt \
        https://cacerts.digicert.com/DigiCertGlobalG2TLSRSASHA2562020CA1-1.crt.pem \
 && update-ca-certificates \
 && rm /usr/bin/curl  # curl was only needed to fetch the cert at build time

WORKDIR /app

# Install Python deps in their own layer so source changes don't bust
# the dependency cache.
COPY requirements.txt ./
RUN pip install -r requirements.txt

# Copy only the application code. Tests, scripts/_probe, and the .git
# directory are excluded by .dockerignore.
COPY src/ ./src/

# Pre-create the data tree and give the non-root user ownership.
RUN useradd --create-home --shell /bin/bash pipeline \
 && mkdir -p /app/data/downloads /app/data/transcripts \
             /app/data/audio_chunks /app/data/logs \
 && chown -R pipeline:pipeline /app

USER pipeline

# Default knobs that make sense inside a container. All can be
# overridden at `docker run` time via -e or via env_file.
ENV MI_DB_PATH=/app/data/videos.db \
    MI_DOWNLOAD_DIR=/app/data/downloads \
    MI_TRANSCRIPT_DIR=/app/data/transcripts \
    MI_AUDIO_CHUNK_DIR=/app/data/audio_chunks \
    MI_LOG_DIR=/app/data/logs \
    MI_LOG_FORMAT=json \
    MI_TRANSCRIBER=whisper_api

# `docker run mi-legislature <subcommand>` works just like the CLI.
# Examples:
#   docker run --rm -v ./data:/app/data --env-file .env mi-legislature status
#   docker run --rm -v ./data:/app/data --env-file .env mi-legislature run-once
# For scheduled runs, point cron / Task Scheduler at `docker run ... run-once`.
ENTRYPOINT ["python", "-m", "src.main"]
CMD ["run-once"]
