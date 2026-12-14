#!/usr/bin/env bash
# Creates, drives and deletes one Azure VM for #528 gate benchmarks
# (docs/plans/2026-12-11-issue-528-gate-campaign.md, sections 4 and 5).
#
#   azure-gate.sh create [SKU] [REGION...]   resource group, VM, SSH rule for this workstation only, 08:00 UTC shutdown
#   azure-gate.sh prepare                    install podman and the ASP.NET Core 10 runtime; data directory on the local disk
#   azure-gate.sh push NAME DIR              copy a bench binary directory to the VM as arm NAME
#   azure-gate.sh harness                    copy compare.py and ab.py to the VM
#   azure-gate.sh ab LABEL AB_ARGS...        run ab.py on the VM in the background; --arm NAME=PUSHED[:ENV]
#   azure-gate.sh wait LABEL                 block until the ab run LABEL finishes, then print its summary
#   azure-gate.sh collect LABEL [DEST]       copy results/LABEL back (default DEST: ./bench-results)
#   azure-gate.sh run CMD...                 run a command on the VM
#   azure-gate.sh delete                     delete the resource group and wait for it to go
#   azure-gate.sh status                     list every campaign resource group in the subscription
#
# State lives in $AZ_GATE_STATE (default ~/.cache/bifrost-azure-gate): the subscription id, SSH key, VM address.
# Set AZ_GATE_SUBSCRIPTION to a subscription name or id the first time.
set -euo pipefail

STATE=${AZ_GATE_STATE:-$HOME/.cache/bifrost-azure-gate}
RG=${AZ_GATE_RG:-rg-bifrost-bench-528}
VM=${AZ_GATE_VM:-bench528}
TAG_PURPOSE=bifrost-528-gate-bench
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
BENCH_DIR=$REPO/verification/benchmarks/postgres-dispatch

mkdir -p "$STATE"
chmod 700 "$STATE"

die() { echo "azure-gate: $*" >&2; exit 1; }

subscription() {
  if [[ -s $STATE/subscription ]]; then
    cat "$STATE/subscription"
    return
  fi
  [[ -n ${AZ_GATE_SUBSCRIPTION:-} ]] || die "set AZ_GATE_SUBSCRIPTION to the subscription name or id"
  local id
  id=$(az account list --query "[?name=='$AZ_GATE_SUBSCRIPTION' || id=='$AZ_GATE_SUBSCRIPTION'].id | [0]" -o tsv)
  [[ -n $id ]] || die "subscription $AZ_GATE_SUBSCRIPTION not found"
  echo "$id" > "$STATE/subscription"
  echo "$id"
}

key() {
  [[ -f $STATE/id_ed25519 ]] || ssh-keygen -q -t ed25519 -N '' -C bifrost-bench -f "$STATE/id_ed25519"
  echo "$STATE/id_ed25519"
}

vm_ip() { [[ -s $STATE/ip ]] || die "no VM recorded; run create first"; cat "$STATE/ip"; }

ssh_vm() { ssh -i "$(key)" -o UserKnownHostsFile="$STATE/known_hosts" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=20 "bench@$(vm_ip)" "$@"; }

cmd_create() {
  local sku=${1:-Standard_D8ds_v5}
  shift || true
  local regions=("$@")
  [[ ${#regions[@]} -gt 0 ]] || regions=(centralus eastus southcentralus eastus2 westus2)
  local sub ip pub created=""
  sub=$(subscription)
  ip=$(curl -s --max-time 10 https://api.ipify.org)
  [[ $ip =~ ^[0-9.]+$ ]] || die "could not read this workstation's public IP"
  pub="$(key).pub"
  for loc in "${regions[@]}"; do
    if ! az group create --subscription "$sub" -n "$RG" -l "$loc" \
        --tags purpose=$TAG_PURPOSE delete-after="$(date -u -d tomorrow +%F)" -o none 2> "$STATE/group.err"; then
      echo "azure-gate: group create failed in $loc: $(tr '\n' ' ' < "$STATE/group.err")" >&2
      continue
    fi
    if az vm create --subscription "$sub" -g "$RG" -n "$VM" -l "$loc" --size "$sku" \
        --image Canonical:ubuntu-24_04-lts:server:latest --admin-username bench --ssh-key-values "$pub" \
        --public-ip-sku Standard --nsg-rule NONE --os-disk-size-gb 64 --tags purpose=$TAG_PURPOSE \
        -o tsv --query publicIpAddress > "$STATE/ip" 2> "$STATE/create.err"; then
      created=$loc
      break
    fi
    echo "azure-gate: $sku unavailable in $loc: $(grep -o -E '\([A-Za-z]+\)' "$STATE/create.err" | sort -u | tr '\n' ' ')" >&2
    az group delete --subscription "$sub" -n "$RG" --yes -o none || true
  done
  [[ -n $created ]] || die "no region could create $sku"
  echo "$created" > "$STATE/location"
  echo "$sku" > "$STATE/sku"
  date -u +%s > "$STATE/created_epoch"
  az network nsg rule create --subscription "$sub" -g "$RG" --nsg-name "${VM}NSG" -n ssh-from-workstation \
    --priority 1000 --access Allow --protocol Tcp --direction Inbound \
    --source-address-prefixes "$ip/32" --destination-port-ranges 22 -o none
  az vm auto-shutdown --subscription "$sub" -g "$RG" -n "$VM" --time 0800 --location "$created" -o none
  echo "created $VM ($sku) in $created at $(vm_ip); SSH allowed from this workstation only"
}

cmd_prepare() {
  ssh_vm 'set -e
    for i in $(seq 1 30); do sudo fuser /var/lib/dpkg/lock-frontend >/dev/null 2>&1 || break; sleep 5; done
    sudo apt-get update -qq >/dev/null
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq aspnetcore-runtime-10.0 podman python3 >/tmp/apt.log 2>&1
    sudo mkdir -p /mnt/pgdata && sudo chown bench:bench /mnt/pgdata
    podman pull -q docker.io/library/postgres:16 >/dev/null
    mkdir -p ~/bench/arms ~/bench/results ~/bench/harness
    echo "runtime: $(dotnet --list-runtimes | grep AspNetCore | tail -1)"
    echo "podman:  $(podman --version)"
    echo "cpu:     $(lscpu | sed -n "s/^Model name: *//p")  nproc=$(nproc)"
    echo "disk:    $(df -hT /mnt | tail -1)"'
}

cmd_push() {
  local name=${1:?arm name} dir=${2:?bench binary directory}
  [[ -d $dir ]] || die "$dir is not a directory"
  ssh_vm "rm -rf ~/bench/arms/$name && mkdir -p ~/bench/arms/$name"
  tar -C "$dir" -czf - . | ssh_vm "tar -C ~/bench/arms/$name -xzf -"
  echo "pushed $dir as arm $name"
}

cmd_harness() {
  tar -C "$BENCH_DIR" -czf - compare.py ab.py | ssh_vm 'mkdir -p ~/bench/harness && tar -C ~/bench/harness -xzf -'
  echo "pushed compare.py and ab.py"
}

cmd_ab() {
  local label=${1:?label}
  shift
  local args=() a
  # Rewrite --arm NAME=PUSHED[:KEY=VAL,...] so PUSHED names an arm directory copied with push.
  while [[ $# -gt 0 ]]; do
    a=$1
    shift
    if [[ $a == --arm ]]; then
      local spec=${1:?--arm needs NAME=PUSHED[:ENV]} name rest
      shift
      name=${spec%%=*}
      rest=${spec#*=}
      [[ $name != "$spec" ]] || die "--arm expects NAME=PUSHED[:ENV], got $spec"
      args+=(--arm "$name=/home/bench/bench/arms/$rest")
    else
      args+=("$a")
    fi
  done
  ssh_vm "cd ~/bench || exit 1; mkdir -p results/$label; nohup python3 harness/ab.py ${args[*]@Q} \
    --store-data-dir /mnt/pgdata --out results/$label > results/$label/ab.log 2>&1 < /dev/null & echo \$! > results/$label/pid; echo started $label"
}

cmd_wait() {
  local label=${1:?label}
  ssh_vm "pid=\$(cat ~/bench/results/$label/pid); while kill -0 \$pid 2>/dev/null; do sleep 15; done; cat ~/bench/results/$label/summary.txt 2>/dev/null || tail -30 ~/bench/results/$label/ab.log"
}

cmd_collect() {
  local label=${1:?label} dest=${2:-./bench-results}
  mkdir -p "$dest"
  ssh_vm "tar -C ~/bench/results -czf - $label" | tar -C "$dest" -xzf -
  echo "collected $dest/$label"
}

cmd_delete() {
  local sub
  sub=$(subscription)
  if [[ $(az group exists --subscription "$sub" -n "$RG") == true ]]; then
    az group delete --subscription "$sub" -n "$RG" --yes -o none
  fi
  if [[ -s $STATE/created_epoch ]]; then
    local hours
    hours=$(( ($(date -u +%s) - $(cat "$STATE/created_epoch") + 3599) / 3600 ))
    echo "$(date -u +%FT%TZ) $(cat "$STATE/sku" 2>/dev/null) $(cat "$STATE/location" 2>/dev/null) ${hours}h" >> "$STATE/usage.log"
  fi
  rm -f "$STATE/ip" "$STATE/known_hosts" "$STATE/created_epoch"
  echo "deleted $RG; usage so far:"
  cat "$STATE/usage.log" 2>/dev/null || true
}

cmd_status() {
  az group list --subscription "$(subscription)" --tag purpose=$TAG_PURPOSE --query '[].{name:name, location:location, deleteAfter:tags."delete-after"}' -o table
}

case ${1:-} in
  create|prepare|push|harness|ab|wait|collect|delete|status) c=$1; shift; "cmd_$c" "$@" ;;
  run) shift; ssh_vm "$@" ;;
  *) sed -n '2,17p' "$0"; exit 2 ;;
esac
