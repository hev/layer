#!/usr/bin/env bash
# Reviewed hook: only public routing/rule/identity identifiers; no bearer tokens.
set -euo pipefail
# Root-owned config is supplied by cloud-init using non-secret Terraform inputs.
# shellcheck source=/dev/null
source /etc/teleport-azure.conf
[[ ${TELEPORT_PROXY:?} =~ ^[a-zA-Z0-9.-]+:443$ ]] || exit 1
[[ ${TELEPORT_TOKEN_NAME:?} =~ ^[a-zA-Z0-9_-]+$ ]] || exit 1
[[ ${TELEPORT_AZURE_CLIENT_ID:?} =~ ^[a-fA-F0-9-]{36}$ ]] || exit 1
version=18.11.10
case $(uname -m) in
  x86_64) arch=amd64 ;;
  aarch64) arch=arm64 ;;
  *) echo 'Unsupported architecture' >&2; exit 1 ;;
esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
url="https://cdn.teleport.dev/teleport-v${version}-linux-${arch}-bin.tar.gz"
curl --proto '=https' --proto-redir '=https' -fsSL "$url" -o teleport.tar.gz
curl --proto '=https' --proto-redir '=https' -fsSL "$url.sha256" -o teleport.sha256
echo "$(cut -d ' ' -f1 teleport.sha256)  teleport.tar.gz" | sha256sum -c -
tar -xzf teleport.tar.gz
./teleport/install
umask 077
cat > /etc/teleport.yaml <<YAML
version: v3
teleport:
  data_dir: /var/lib/teleport
  proxy_server: "${TELEPORT_PROXY}"
  join_params:
    method: azure
    token_name: "${TELEPORT_TOKEN_NAME}"
    azure:
      client_id: "${TELEPORT_AZURE_CLIENT_ID}"
auth_service:
  enabled: false
proxy_service:
  enabled: false
ssh_service:
  enabled: true
  listen_addr: 127.0.0.1:3022
  labels:
    purpose: cluster-ops
    cloud: azure
YAML
cat > /etc/systemd/system/teleport.service <<'UNIT'
[Unit]
Description=Teleport Azure SSH agent
After=network-online.target
Wants=network-online.target
[Service]
ExecStart=/usr/local/bin/teleport start --config=/etc/teleport.yaml
Restart=on-failure
LimitNOFILE=524288
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now teleport
systemctl restart teleport
