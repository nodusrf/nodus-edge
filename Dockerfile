# RELEASE: nodusrf/nodus-edge Dockerfile
# NodusNet Edge — Docker Image
# Multi-stage build: compile RTLSDR-Airband + Direwolf from source, install Python package
#
# Build:  docker build -t nodus-edge .
# Run:    docker compose up -d

# ---------------------------------------------------------------------------
# Stage 1a: RTL-SDR Blog driver + RTLSDR-Airband v7.0.1 (NFM)
# Debian bookworm librtlsdr does not detect an RTL-SDR Blog V4 and logs
# "PLL not locked". Link airband against github.com/rtlsdrblog/rtl-sdr-blog.
# ---------------------------------------------------------------------------
FROM python:3.12.3-slim-bookworm AS rtlsdr-builder

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        cmake \
        pkg-config \
        git \
        ca-certificates \
        libusb-1.0-0-dev \
        libfftw3-dev \
        libconfig++-dev \
        libmp3lame-dev \
        libshout3-dev \
    && rm -rf /var/lib/apt/lists/*

# Commit that logs "RTL-SDR Blog V4 Detected" for the R828D Blog V4.
ARG RTLSDR_BLOG_REF=81c394da3c97542734d16899d8b34c2fb62d76ba
RUN git init /tmp/rtl-sdr \
    && git -C /tmp/rtl-sdr remote add origin https://github.com/rtlsdrblog/rtl-sdr-blog \
    && git -C /tmp/rtl-sdr fetch --depth 1 origin ${RTLSDR_BLOG_REF} \
    && git -C /tmp/rtl-sdr checkout --detach FETCH_HEAD \
    && cmake -S /tmp/rtl-sdr -B /tmp/rtl-sdr/build \
        -DINSTALL_UDEV_RULES=OFF \
        -DDETACH_KERNEL_DRIVER=ON \
        -DCMAKE_INSTALL_LIBDIR=lib \
    && cmake --build /tmp/rtl-sdr/build -j"$(nproc)" \
    && cmake --install /tmp/rtl-sdr/build \
    && ldconfig \
    && strings /usr/local/lib/librtlsdr.so | grep -F "RTL-SDR Blog V4 Detected"

ARG RTL_AIRBAND_REF=v7.0.1
RUN git clone --depth 1 --branch ${RTL_AIRBAND_REF} https://github.com/rtl-airband/RTLSDR-Airband /tmp/rtl-airband \
    && cd /tmp/rtl-airband \
    && sed -i 's/lame_set_VBR(lame, vbr_mtrh)/lame_set_VBR(lame, vbr_off)/' src/output.cpp \
    && sed -i 's/lame_set_brate(lame, 16)/lame_set_brate(lame, 48)/' src/output.cpp \
    && sed -i 's/lame_set_quality(lame, 7)/lame_set_quality(lame, 2)/' src/output.cpp \
    && cmake -S /tmp/rtl-airband -B /tmp/rtl-airband/build \
        -DNFM=ON -DRTLSDR=ON -DPULSEAUDIO=OFF -DSOAPYSDR=OFF -DPLATFORM=generic \
    && cmake --build /tmp/rtl-airband/build -j"$(nproc)"

# ---------------------------------------------------------------------------
# Stage 1b: Build Direwolf from source (APRS software TNC)
# ---------------------------------------------------------------------------
FROM python:3.12.3-slim-bookworm AS direwolf-builder

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        cmake \
        git \
        libasound2-dev \
        libudev-dev \
    && rm -rf /var/lib/apt/lists/*

RUN git clone --depth 1 https://github.com/wb2osz/direwolf /tmp/direwolf \
    && cd /tmp/direwolf \
    && mkdir build && cd build \
    && cmake -DUNITTEST=0 .. \
    && make -j"$(nproc)"

# ---------------------------------------------------------------------------
# Stage 2: Runtime image
# ---------------------------------------------------------------------------
FROM python:3.12.3-slim-bookworm

LABEL org.opencontainers.image.source=https://github.com/nodusrf/nodus-edge
LABEL org.opencontainers.image.license=GPL-3.0-only

# Runtime libraries. librtlsdr comes from the Blog fork copied below,
# not Debian librtlsdr0, or the loader picks the driver that misses Blog V4.
RUN apt-get update && apt-get install -y --no-install-recommends \
        libusb-1.0-0 \
        libfftw3-single3 \
        libconfig++9v5 \
        libmp3lame0 \
        libshout3 \
        sox \
        libsox-fmt-mp3 \
        ffmpeg \
        usbutils \
    && rm -rf /var/lib/apt/lists/*

COPY --from=rtlsdr-builder /usr/local/lib/librtlsdr.so* /usr/local/lib/
COPY --from=rtlsdr-builder /usr/local/bin/rtl_test /usr/local/bin/rtl_test
COPY --from=rtlsdr-builder /tmp/rtl-airband/build/src/rtl_airband /usr/local/bin/rtl_airband
RUN ldconfig \
    && ldd /usr/local/bin/rtl_airband \
    && strings /usr/local/lib/librtlsdr.so | grep -F "RTL-SDR Blog V4 Detected" \
    && rtl_airband --help || true

# Copy compiled Direwolf binary (APRS software TNC)
COPY --from=direwolf-builder /tmp/direwolf/build/src/direwolf /usr/local/bin/direwolf
RUN ldd /usr/local/bin/direwolf && direwolf --help || true

# Version injection (set by CI via --build-arg)
ARG NODUS_VERSION=dev
ENV NODUS_VERSION=${NODUS_VERSION}

# Install Python package from source
WORKDIR /app
COPY src/pyproject.toml /app/
COPY src/nodus_edge/ /app/nodus_edge/
RUN pip install --no-cache-dir .

# Bake national all-band repeater data as the default. Edge nodes can still
# override via docker-compose volume mount (./repeaters.json:/app/nodus_edge/data/repeaters.json:ro)
RUN cp /app/nodus_edge/data/repeaters_2m_us.json /app/nodus_edge/data/repeaters.json

# Default directories
RUN mkdir -p /data/output /data/fm_capture

# Image digest — set at runtime by the updater or compose env.
# Required for REM compliance check-in. Empty = REM rejects.
ENV NODUS_IMAGE_DIGEST=""

ENV NODUS_EDGE_MODE=fm \
    NODUS_EDGE_OUTPUT_DIR=/data/output \
    NODUS_EDGE_FM_CAPTURE_DIR=/data/fm_capture \
    NODUS_EDGE_FM_SCANNER_BACKEND=airband \
    NODUS_EDGE_FM_GAIN=28 \
    NODUS_EDGE_FM_AIRBAND_SQUELCH_SNR_DB=9.7 \
    NODUS_EDGE_WHISPER_VAD_FILTER=false \
    NODUS_EDGE_FM_HALLUCINATION_FILTER_ENABLED=true \
    NODUS_EDGE_FM_MORSE_DETECTION_ENABLED=true \
    NODUS_EDGE_FM_EXTRACT_CALLSIGNS=true \
    NODUS_EDGE_LOG_LEVEL=INFO

ENTRYPOINT ["python", "-m", "nodus_edge"]
