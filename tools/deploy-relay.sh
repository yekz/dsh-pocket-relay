#!/usr/bin/env bash
# 从 Mac 一键把自建中转部署到服务器（传代码 + 远端执行 setup.sh）
#
# 用法（--host 必填）：
#   ./tools/deploy-relay.sh --host user@your-server.example.com
#   ./tools/deploy-relay.sh --host user@your-server.example.com --key ~/.ssh/relay.pem
#   ./tools/deploy-relay.sh --host user@your-server.example.com --run
#
# 不传 --run 时只上传并打印远端要执行的命令（有些服务器 www 用户没有 sudo，
# 需要在宝塔终端/root shell 里手动跑一次）。
#
# 远端安装时还要传 DOMAIN=<你的域名>（见 server/setup.sh 顶部说明）。

set -euo pipefail

HOST=""
KEY=""
REMOTE_DIR="~/dsh-pocket-deploy"
RUN=0

while [ $# -gt 0 ]; do
  case "$1" in
    --host) HOST="$2"; shift 2 ;;
    --key)  KEY="$2"; shift 2 ;;
    --dir)  REMOTE_DIR="$2"; shift 2 ;;
    --run)  RUN=1; shift ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) echo "未知参数 $1"; exit 2 ;;
  esac
done

[ -n "$HOST" ] || { echo "缺少 --host（例如 --host user@your-server.example.com）"; exit 2; }
if [ "$RUN" = "1" ] && [ -z "${DOMAIN:-}" ]; then
  echo "缺少 DOMAIN：--run 远端安装需要 DOMAIN=<你的域名>（例如 DOMAIN=relay.example.com）"
  exit 2
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

SSH_OPTS=(-o StrictHostKeyChecking=accept-new)
[ -n "$KEY" ] && SSH_OPTS+=(-i "$KEY")

echo "== 上传 server/、lib/relay-protocol.mjs 与 lib/generated/contracts.mjs → ${HOST}:${REMOTE_DIR}/"
rsync -av --relative \
  "${SSH_OPTS[@]}" \
  lib/relay-protocol.mjs lib/generated/contracts.mjs server/ \
  "${HOST}:${REMOTE_DIR}/"

if [ "$RUN" = "1" ]; then
  echo "== 远端执行 setup.sh（需要 root；DOMAIN 必须一起传）"
  ssh -t "${SSH_OPTS[@]}" "$HOST" "sudo DOMAIN='${DOMAIN}' bash ${REMOTE_DIR}/server/setup.sh"
else
  cat <<EOF

== 上传完成。接着在服务器上（root / 宝塔终端）执行：

   sudo DOMAIN=<你的域名> bash ${REMOTE_DIR}/server/setup.sh

脚本会：装依赖 → 生成密钥（已存在则复用）→ 写 systemd 与 nginx →
重启并自检，最后把「中转地址 + 密钥」打印出来，粘到 dsh-pocket 设置页即可。
EOF
fi
