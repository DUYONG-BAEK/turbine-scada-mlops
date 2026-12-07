#!/usr/bin/env bash
# 7단계 모니터링(드리프트 계산) 이미지 빌드 → 로컬 레지스트리 푸시. 호스트에서 root로 실행.
set -euo pipefail
cd "$(dirname "$0")/monitor"

IMAGE=${IMAGE:-localhost:5000/windfc-monitor:0.1.1}

podman build -t "$IMAGE" -f Containerfile .
podman push "$IMAGE"
echo "== 이미지 안 패키지 (/opt/pip-freeze.txt) =="
podman run --rm --entrypoint cat "$IMAGE" /opt/pip-freeze.txt
echo "빌드·푸시 완료: $IMAGE"
