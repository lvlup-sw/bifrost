#!/usr/bin/env bash
# Creates, drives and deletes one Azure VM for #528 gate benchmarks
# (docs/plans/2026-12-11-issue-528-gate-campaign.md, sections 4 and 5).
#
#   azure-gate.sh create [SKU] [REGION...]   resource group, VM, SSH rule for this workstation only, daily shutdown AZ_GATE_HOURS from now (1 to 23, default 12)
#   azure-gate.sh start                      start the VM again after its shutdown, with a new shutdown time; then run prepare again
#   azure-gate.sh prepare                    mount the local NVMe, put container storage on it, install the toolchains
#   azure-gate.sh push NAME DIR              copy a bench binary directory to the VM as arm NAME
#   azure-gate.sh harness                    copy the benchmark scripts and their profile to the VM
#   azure-gate.sh source                     check out this clean commit on the VM
#   azure-gate.sh compare LABEL ARGS...      run compare.py from that checkout in the background and print the time until the shutdown
#                                            (repeat with --resume-from-round to continue; it takes the image digests of host.json)
#   azure-gate.sh ab LABEL AB_ARGS...        run ab.py on the VM in the background; --arm NAME=PUSHED[:ENV]
#   azure-gate.sh wait LABEL                 block until the ab run LABEL or compare finishes, print its summary, and return its exit code
#   azure-gate.sh collect LABEL [DEST]       copy results/LABEL back without its copy of the drivers (default DEST: ./bench-results)
#   azure-gate.sh run CMD...                 run a command on the VM, for example qualify.py before collect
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
MOUNT=/mnt/nvme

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

label_ok() { [[ $1 =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || die "invalid label $1"; }

ssh_vm() { ssh -i "$(key)" -o UserKnownHostsFile="$STATE/known_hosts" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=20 -o ServerAliveInterval=30 "bench@$(vm_ip)" "$@"; }

# The shutdown repeats each day at one time, so 24 hours or more would stop the VM too early.
shutdown_hours() {
  local hours=${AZ_GATE_HOURS:-12}
  [[ $hours =~ ^[0-9]+$ ]] && (( 10#$hours >= 1 && 10#$hours <= 23 )) || die "AZ_GATE_HOURS must be 1 to 23, not $hours; a longer session continues after start and prepare"
  echo $((10#$hours))
}

public_ip() {
  local ip
  ip=$(curl -s --max-time 10 https://api.ipify.org)
  [[ $ip =~ ^[0-9.]+$ ]] || die "could not read this workstation's public IP"
  echo "$ip"
}

# allow_and_limit SUBSCRIPTION WORKSTATION_IP LOCATION HOURS
allow_and_limit() {
  local at
  at=$(date -u -d "+$4 hours" +%s)
  az network nsg rule create --subscription "$1" -g "$RG" --nsg-name "${VM}NSG" -n ssh-from-workstation \
    --priority 1000 --access Allow --protocol Tcp --direction Inbound \
    --source-address-prefixes "$2/32" --destination-port-ranges 22 -o none
  az vm auto-shutdown --subscription "$1" -g "$RG" -n "$VM" --time "$(date -u -d "@$at" +%H%M)" --location "$3" -o none
  echo "$at" > "$STATE/shutdown_epoch"
}

remaining() {
  [[ -s $STATE/shutdown_epoch ]] || { echo "the shutdown time of the VM is not recorded"; return; }
  local left=$(( $(cat "$STATE/shutdown_epoch") - $(date -u +%s) ))
  (( left > 0 )) || die "the VM had its shutdown $(( -left / 60 )) minutes ago; run start and prepare"
  echo "the VM stops in $((left / 3600)) h $((left % 3600 / 60)) min; the README has the estimate for each suite"
}

cmd_create() {
  local sku=${1:-Standard_D8ds_v5}
  shift || true
  local regions=("$@")
  [[ ${#regions[@]} -gt 0 ]] || regions=(centralus eastus southcentralus eastus2 westus2)
  local hours sub ip pub created=""
  hours=$(shutdown_hours)
  sub=$(subscription)
  ip=$(public_ip)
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
  allow_and_limit "$sub" "$ip" "$created" "$hours"
  echo "created $VM ($sku) in $created at $(vm_ip); SSH allowed from this workstation only"
}

cmd_start() {
  local hours sub ip
  hours=$(shutdown_hours)
  sub=$(subscription)
  ip=$(public_ip)
  az vm start --subscription "$sub" -g "$RG" -n "$VM" -o none
  az vm show --subscription "$sub" -g "$RG" -n "$VM" -d --query publicIps -o tsv > "$STATE/ip"
  allow_and_limit "$sub" "$ip" "$(cat "$STATE/location")" "$hours"
  echo "started $VM at $(vm_ip); its local disk can be empty, so run prepare before compare"
}

cmd_prepare() {
  ssh_vm "bash -s -- $MOUNT" < "$HERE/azure-prepare.sh"
}

cmd_push() {
  local name=${1:?arm name} dir=${2:?bench binary directory}
  [[ -d $dir ]] || die "$dir is not a directory"
  ssh_vm "rm -rf ~/bench/arms/$name && mkdir -p ~/bench/arms/$name"
  tar -C "$dir" -czf - . | ssh_vm "tar -C ~/bench/arms/$name -xzf -"
  echo "pushed $dir as arm $name"
}

cmd_harness() {
  (cd "$BENCH_DIR" && tar -czf - ./*.py ./*.json) | ssh_vm 'rm -rf ~/bench/harness && mkdir -p ~/bench/harness && tar -C ~/bench/harness -xzf -'
  echo "pushed the benchmark scripts and profile"
}

cmd_source() {
  local commit
  [[ -z $(git -C "$REPO" status --porcelain) ]] || die "commit or stash the local changes first"
  commit=$(git -C "$REPO" rev-parse HEAD)
  git -C "$REPO" bundle create -q - HEAD --tags | ssh_vm "mkdir -p ~/bench && cat > ~/bench/source.bundle && rm -rf ~/bench/source && git clone -q ~/bench/source.bundle ~/bench/source && git -C ~/bench/source checkout -q --detach $commit && [[ \$(git -C ~/bench/source rev-parse HEAD) == $commit ]]"
  echo "checked out $commit on the VM"
}

# Runs a command on the VM in its own session. The exit code goes to results/LABEL.exit.
start_detached() {
  local label=$1 command=$2 script
  script="cd ~/bench || exit 1; $command > results/$label.log 2>&1; echo \$? > results/$label.exit"
  ssh_vm "cd ~/bench || exit 1; mkdir -p results
    if [[ -e results/$label.pid && ! -e results/$label.exit ]] && kill -0 \"\$(cat results/$label.pid)\" 2>/dev/null; then echo '$label is still running' >&2; exit 1; fi
    rm -f results/$label.exit
    setsid nohup bash -lc ${script@Q} > /dev/null 2>&1 < /dev/null &
    echo \$! > results/$label.pid"
  echo "started $label"
}

cmd_compare() {
  local label=${1:?label}
  shift
  label_ok "$label"
  remaining
  start_detached "$label" "GOTOOLCHAIN=auto python3 source/verification/benchmarks/postgres-dispatch/compare.py results/$label --engine docker --store-data-dir $MOUNT/pgdata ${*@Q}"
}

cmd_ab() {
  local label=${1:?label}
  shift
  label_ok "$label"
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
      args+=(--arm "$name=arms/$rest")
    else
      args+=("$a")
    fi
  done
  start_detached "$label" "python3 harness/ab.py --engine docker ${args[*]@Q} --store-data-dir $MOUNT/pgdata --out results/$label"
}

cmd_wait() {
  local label=${1:?label} code misses=0
  label_ok "$label"
  # One short connection per check, so a dropped connection does not end the wait. Ten in a row do.
  while true; do
    code=$(ssh_vm "cd ~/bench/results || exit 1; if [[ -e $label.exit ]]; then cat $label.exit; elif kill -0 \"\$(cat $label.pid)\" 2>/dev/null; then echo running; else echo lost; fi") || code=unreachable
    if [[ $code == unreachable ]]; then
      misses=$((misses + 1))
      (( misses < 10 )) || die "$label: the VM did not answer 10 times in a row"
    else
      misses=0
      [[ $code == running ]] || break
    fi
    sleep "${AZ_GATE_POLL:-60}"
  done
  ssh_vm "cat ~/bench/results/$label/summary.txt 2>/dev/null || tail -30 ~/bench/results/$label.log"
  [[ $code =~ ^[0-9]+$ ]] || die "$label stopped without an exit code; the VM may have restarted"
  echo "$label exited with code $code"
  return "$code"
}

cmd_collect() {
  local label=${1:?label} dest=${2:-./bench-results}
  label_ok "$label"
  mkdir -p "$dest"
  ssh_vm "cd ~/bench/results && tar --exclude=$label/drivers -czf - \$(ls -d $label $label.log $label.exit 2>/dev/null)" | tar -C "$dest" -xzf -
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
  rm -f "$STATE/ip" "$STATE/known_hosts" "$STATE/created_epoch" "$STATE/shutdown_epoch"
  echo "deleted $RG; usage so far:"
  cat "$STATE/usage.log" 2>/dev/null || true
}

cmd_status() {
  az group list --subscription "$(subscription)" --tag purpose=$TAG_PURPOSE --query '[].{name:name, location:location, deleteAfter:tags."delete-after"}' -o table
}

case ${1:-} in
  create|start|prepare|push|harness|source|compare|ab|wait|collect|delete|status) c=$1; shift; "cmd_$c" "$@" ;;
  run) shift; ssh_vm "$@" ;;
  *) sed -n '2,21p' "$0"; exit 2 ;;
esac
