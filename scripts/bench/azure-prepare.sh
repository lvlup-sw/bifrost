#!/usr/bin/env bash
# Runs on the benchmark VM: azure-gate.sh prepare sends it over SSH.
set -euo pipefail
mount=$1
node=v22.24.0
node_sha=d97f6cf3dcda8aac8401ffc168b0e6b6debb387a10816752e40e4bc88de33fa2

die() { echo "azure-prepare: $*" >&2; exit 1; }

# D8ds_v5: the platform formats the local SSD and mounts it at /mnt, so $mount is a directory on it.
# FXmds_v2 and the v6 sizes: the local NVMe disk arrives raw, and is raw again after a deallocation.
device() { stat -c %d "$1"; }
sudo mkdir -p "$mount"
if [[ $(device "$mount") == "$(device /)" ]]; then
  disk=$(lsblk -dpno NAME,MODEL | awk '/Microsoft NVMe Direct Disk/ { print $1; exit }')
  [[ -n $disk ]] || die "no local disk; choose a size that has one"
  if [[ $(lsblk -dno LABEL "$disk") != bifrost-bench ]]; then
    [[ -z $(lsblk -no FSTYPE,MOUNTPOINT "$disk" | tr -d '[:space:]') ]] || die "$disk is not empty"
    sudo mkfs.ext4 -q -L bifrost-bench -E nodiscard "$disk"
  fi
  sudo mount -o noatime "$disk" "$mount"
fi
sudo mkdir -p "$mount/docker" "$mount/pgdata"
sudo chown "$(id -u):$(id -g)" "$mount/pgdata"

# Written before the first start of the service, so no image or volume lands on the OS disk.
sudo mkdir -p /etc/docker
printf '{"data-root":"%s/docker"}\n' "$mount" | sudo tee /etc/docker/daemon.json > /dev/null
# A session that continues after a restart needs the same .NET, container runtime and kernel, and compare.py refuses others.
# So nothing upgrades a package later: not the timers of Ubuntu, which would also load the host, and not a second run.
sudo systemctl disable --now apt-daily.timer apt-daily-upgrade.timer
sudo apt-get -o DPkg::Lock::Timeout=300 update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=300 install -y -qq --no-upgrade \
  dotnet-sdk-10.0 docker.io golang-go git python3 xz-utils
sudo systemctl restart docker
sudo usermod -aG docker "$(id -un)"
[[ $(sudo docker info --format '{{.DockerRootDir}}') == "$mount/docker" ]] || die "Docker does not use $mount"

archive=$(mktemp)
trap 'rm -f "$archive"' EXIT
curl -fsSL "https://nodejs.org/dist/$node/node-$node-linux-x64.tar.xz" -o "$archive"
echo "$node_sha  $archive" | sha256sum -c --quiet
sudo tar -C /usr/local --strip-components=1 -xJf "$archive"

mkdir -p ~/bench/arms ~/bench/results ~/bench/harness
dotnet --version
node --version
lscpu -e=CPU,SOCKET,CORE
df -hT "$mount"
