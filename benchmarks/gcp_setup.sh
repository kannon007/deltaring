#!/usr/bin/env bash
# One-shot Ubuntu 24.04 LTS bootstrap for GCP Compute Engine (e.g., c3-standard-8 / c3-standard-16).
# Installs official Docker Engine + Compose plugin, verifies hardware/disk, and pre-pulls images.
set -euo pipefail

if ! command -v docker >/dev/null 2>&1; then
  echo "==> Installing Docker Engine & Compose plugin..."
  sudo apt-get update
  sudo apt-get install -y ca-certificates curl python3
  sudo install -m 0755 -d /etc/apt/keyrings
  sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  sudo chmod a+r /etc/apt/keyrings/docker.asc
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "${VERSION_CODENAME}") stable" \
    | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update
  sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
  sudo usermod -aG docker "${USER}" || true
fi

echo "==> Host hardware summary:"
lscpu | grep -E 'Model name|CPU\(s\):|Thread|Core' || true
free -h
df -h /

echo "==> Pre-pulling pinned benchmark images..."
sudo docker pull postgres:16-alpine
sudo docker pull mysql:8.0
sudo docker pull clickhouse/clickhouse-server:24-alpine
sudo docker pull chrislusf/seaweedfs:latest
sudo docker pull apache/kafka:3.9.0
sudo docker pull quay.io/debezium/connect:3.7.1.Final
sudo docker pull "${DELTARING_IMAGE:-ghcr.io/kannon007/deltaring:latest}"

echo ""
echo "Setup complete. If this is a fresh shell after adding '${USER}' to the docker group, run 'newgrp docker' first."
echo "Recommended one-shot GCP runs (~1-2h total, delete VM immediately after copying benchmarks/results/):"
echo "  python3 benchmarks/run_bench.py --preset medium --tracks all"
echo "  python3 benchmarks/run_bench.py --preset prod --tracks single"
echo "  python3 benchmarks/run_bench.py --preset prod --tracks multi --multi-tables 32"
