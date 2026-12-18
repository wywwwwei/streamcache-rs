#!/usr/bin/env bash
set -euo pipefail

# Generate deterministic MP4 (~15 MiB) and VOD HLS fixtures for iOS benchmarking.
# Requires: ffmpeg

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT_DIR="${1:-$SCRIPT_DIR/../fixtures}"

if ! command -v ffmpeg >/dev/null 2>&1; then
  echo "error: ffmpeg is required (brew install ffmpeg)" >&2
  exit 1
fi

mkdir -p "$OUT_DIR/hls"

echo "==> Generating $OUT_DIR/sample_15mb.mp4 (~15 MiB, faststart)..."
ffmpeg -y -hide_banner -loglevel error \
  -f lavfi -i testsrc2=size=1280x720:rate=30:duration=30 \
  -f lavfi -i sine=frequency=440:duration=30 \
  -c:v libx264 -b:v 4000k -maxrate 4000k -bufsize 8000k -pix_fmt yuv420p -g 60 \
  -c:a aac -b:a 128k \
  -movflags +faststart \
  "$OUT_DIR/sample_15mb.mp4"

echo "==> Generating VOD HLS playlist & segments under $OUT_DIR/hls/..."
ffmpeg -y -hide_banner -loglevel error \
  -i "$OUT_DIR/sample_15mb.mp4" \
  -c copy \
  -hls_time 4 \
  -hls_playlist_type vod \
  -hls_segment_filename "$OUT_DIR/hls/seg_%03d.ts" \
  "$OUT_DIR/hls/media.m3u8"

cat > "$OUT_DIR/hls/master.m3u8" <<'EOF'
#EXTM3U
#EXT-X-VERSION:3
#EXT-X-STREAM-INF:BANDWIDTH=4200000,RESOLUTION=1280x720
media.m3u8
EOF

ls -lh "$OUT_DIR/sample_15mb.mp4" "$OUT_DIR/hls/master.m3u8" "$OUT_DIR/hls/media.m3u8"
echo "==> Done! Start bench-origin with:"
echo "    cargo run --release -p streamcache-cli -- bench-origin --dir \"$OUT_DIR\" --port 9000 --latency-ms 100 --throttle-kbps 8000"
