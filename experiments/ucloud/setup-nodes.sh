#!/usr/bin/env bash
# Prepare the nodes of a UCloud k3s cluster for the testbed:
#   - load sch_netem now and at boot (delay scenario),
#   - mirror localhost:5000 to the in-cluster registry (registry.yaml), so every
#     node pulls the images pushed through the SSH tunnel.
# k3s reads registries.yaml only at start, so k3s is restarted on a node whose
# mirror changed. Running pods keep running. UCloud's bootstrap writes only
# config.yaml, so registries.yaml survives its maintenance.
#
# Usage: setup-nodes.sh REGISTRY_IP USER@HOST:PORT...
#   REGISTRY_IP  private IP of the control plane, e.g. 172.31.0.3
set -euo pipefail

if [ $# -lt 2 ]; then
	echo "usage: $0 REGISTRY_IP USER@HOST:PORT..." >&2
	exit 2
fi
registry_ip=$1
shift

for target in "$@"; do
	ssh -o BatchMode=yes -p "${target##*:}" "${target%:*}" sudo bash -s "$registry_ip" <<'EOF'
set -euo pipefail
echo sch_netem > /etc/modules-load.d/netem.conf
modprobe sch_netem
desired=$(printf 'mirrors:\n  "localhost:5000":\n    endpoint:\n      - "http://%s:5000"\n' "$1")
if [ "$(cat /etc/rancher/k3s/registries.yaml 2>/dev/null)" != "$desired" ]; then
	printf '%s\n' "$desired" > /etc/rancher/k3s/registries.yaml
	chmod 0600 /etc/rancher/k3s/registries.yaml
	unit=k3s-agent
	systemctl is-active -q k3s && unit=k3s
	systemctl restart "$unit"
	echo "$(hostname): registry mirror written, $unit restarted"
else
	echo "$(hostname): already set up"
fi
EOF
done
