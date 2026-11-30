#!/usr/bin/env bash
# dsh-pocket 自建中转 —— 服务器一次性安装脚本（root 执行，可重复执行）
#
# 用法（在服务器上）：
#   # 1) 先把仓库里的 server/ 和 lib/relay-protocol.mjs 传到服务器，保持相对位置
#   #    例如放到 /root/dsh-pocket-deploy/{server,lib}
#   # 2) 执行
#   bash /root/dsh-pocket-deploy/server/setup.sh
#
# 环境变量：
#   DOMAIN=relay.example.com           公网域名（必填，示例值）
#   PORT=8443                          中转端口（443 被占用时用非标端口）
#   APP_DIR=/www/wwwroot/dsh-pocket-relay
#   RUN_USER=relay                     systemd 运行用户
#   CERT=/etc/nginx/ssl/relay.example.com/fullchain.pem   证书路径（默认按 DOMAIN 推）
#   KEY=/etc/nginx/ssl/relay.example.com/key.pem          私钥路径（默认按 DOMAIN 推）
#   DRY_RUN=1                          只打印将要做什么
#
# 幂等：已存在的 /etc/dsh-pocket-relay.env 不会被覆盖（密钥保持稳定），
#       重复执行只会更新代码与配置并重启服务。

set -euo pipefail

DOMAIN="${DOMAIN:-}"
PORT="${PORT:-8443}"
APP_DIR="${APP_DIR:-/www/wwwroot/dsh-pocket-relay}"
RUN_USER="${RUN_USER:-relay}"
CERT="${CERT:-/etc/nginx/ssl/${DOMAIN}/fullchain.pem}"
KEY="${KEY:-/etc/nginx/ssl/${DOMAIN}/key.pem}"
ENV_FILE="${ENV_FILE:-/etc/dsh-pocket-relay.env}"
UNIT_FILE="${UNIT_FILE:-/etc/systemd/system/dsh-pocket-relay.service}"
DRY_RUN="${DRY_RUN:-0}"

# 找代码根目录：含 server/relay.mjs、lib/relay-protocol.mjs 与 lib/generated/contracts.mjs 的那一层。
# 支持几种放法（都是把仓库的 server/ 与 lib/ 一起传上来）：
#   /root/dsh-pocket-deploy/{server,lib}   → 脚本在 server/ 里，根目录是上一级
#   /root/dsh-pocket-deploy/setup.sh + 同目录的 server/ lib/
#   /root/{server,lib}、当前目录、仓库根
find_src_root() {
  for d in "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)" \
           "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)" \
           "$PWD" /root/dsh-pocket-deploy /root /www/wwwroot/dsh-pocket-relay; do
    if [ -f "$d/server/relay.mjs" ] && [ -f "$d/lib/relay-protocol.mjs" ] && [ -f "$d/lib/generated/contracts.mjs" ]; then
      ( cd "$d" && pwd )
      return 0
    fi
  done
  return 1
}

SRC_ROOT="$(find_src_root || true)"

say()  { printf '\033[1m== %s\033[0m\n' "$*"; }
warn() { printf '\033[33m!! %s\033[0m\n' "$*"; }
die()  { printf '\033[31mxx %s\033[0m\n' "$*" >&2; exit 1; }
run()  { if [ "$DRY_RUN" = "1" ]; then printf '   [dry-run] %s\n' "$*"; else "$@"; fi; }

# ---------- 0. 前置检查 ----------
[ "$DRY_RUN" = "1" ] || [ "$(id -u)" = "0" ] || die "请用 root 执行（sudo bash $0）"
[ -n "$DOMAIN" ] || die "请用 DOMAIN=<你的域名> 指定公网域名（例如 DOMAIN=relay.example.com）"
[ -n "$SRC_ROOT" ] || die "没找到代码。需要这样的目录结构：
  <某个目录>/server/relay.mjs
  <某个目录>/lib/relay-protocol.mjs
  <某个目录>/lib/generated/contracts.mjs
当前脚本位置：$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)；当前目录：$PWD
从 Mac 一条命令传上来：
  rsync -av --relative lib/relay-protocol.mjs lib/generated/contracts.mjs server/ www@<your-host>:/root/dsh-pocket-deploy/
（或在宝塔「文件」里把 server/ 和 lib/ 两个目录上传到 /root/dsh-pocket-deploy/，
  然后把 server/setup.sh 也放进去，执行 bash /root/dsh-pocket-deploy/server/setup.sh）"

NODE_BIN="$(command -v node || true)"
# 宝塔的 Node 不一定在 PATH 里
if [ -z "$NODE_BIN" ]; then
  for c in /www/server/nodejs/v*/bin/node /usr/local/bin/node /opt/node*/bin/node; do
    [ -x "$c" ] && { NODE_BIN="$c"; break; }
  done
fi
[ -n "$NODE_BIN" ] || die "没装 Node（需要 ≥22）。宝塔面板：软件商店 → Node.js 版本管理器"
NODE_MAJOR="$("$NODE_BIN" -p 'process.versions.node.split(".")[0]')"
[ "$NODE_MAJOR" -ge 22 ] || die "Node 版本太低（$("$NODE_BIN" -v)），relay 需要 ≥22"

# 部署配置与 relay.mjs 读同一份协议常量，避免两处端口/上传上限漂移。
read_protocol_constant() {
  "$NODE_BIN" --input-type=module -e "import { $1 } from '${SRC_ROOT}/lib/relay-protocol.mjs'; console.log($1);"
}
RELAY_PORT_BUSY="$(read_protocol_constant RELAY_PORT_BUSY_DEFAULT)"
RELAY_PORT_CONTROL="$(read_protocol_constant RELAY_PORT_CONTROL_DEFAULT)"
RELAY_MAX_UPLOAD="$(read_protocol_constant MAX_UPLOAD_BYTES)"

# 机器上可能装了两套 nginx（系统包 + 宝塔），用 NGINX_BIN 显式指定正在跑的那个
# 机器上常常装了两套 nginx（系统包 /usr/sbin/nginx + 宝塔 /www/server/nginx/sbin/nginx）。
# 只有「正在监听 443 的那个」在真正服务公网，配置必须写到它的 include 目录里，
# 所以这里先按监听进程反查二进制，再按它的主配置找站点目录。
detect_running_nginx() {
  local port pid exe
  for port in 443 80 8443; do
    pid="$(ss -ltnpH "sport = :$port" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2)"
    [ -n "${pid:-}" ] || continue
    exe="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
    case "$exe" in *nginx*) printf '%s\n' "$exe"; return 0 ;; esac
  done
  return 1
}

detect_conf_dir_for() {
  local bin="$1" main dir
  main="$("$bin" -V 2>&1 | tr ' ' '\n' | sed -n 's/^--conf-path=//p' | head -1)"
  main="${main:-/etc/nginx/nginx.conf}"
  for dir in "$(dirname "$main")/conf.d" /www/server/panel/vhost/nginx "$(dirname "$main")/sites-enabled" /etc/nginx/sites-enabled; do
    [ -d "$dir" ] || continue
    grep -qE "include[[:space:]]+${dir}/\*\.conf" "$main" 2>/dev/null && { printf '%s\n' "$dir"; return 0; }
  done
  for dir in "$(dirname "$main")/conf.d" /www/server/panel/vhost/nginx; do
    [ -d "$dir" ] && { printf '%s\n' "$dir"; return 0; }
  done
  return 1
}

if [ -z "${NGINX_BIN:-}" ]; then
  NGINX_BIN="$(detect_running_nginx || true)"
  [ -n "${NGINX_BIN:-}" ] && say "nginx（按监听进程反查） $NGINX_BIN"
fi
if [ -z "${NGINX_BIN:-}" ]; then
  NGINX_BIN="$(command -v nginx || true)"
  [ -z "$NGINX_BIN" ] && [ -x /www/server/nginx/sbin/nginx ] && NGINX_BIN=/www/server/nginx/sbin/nginx
fi
if [ -z "${NGINX_BIN:-}" ]; then
  [ "$DRY_RUN" = "1" ] || die "找不到 nginx"
  warn "本机没有 nginx（dry-run 继续，按 /etc/nginx 假设）"
  NGINX_BIN=/usr/sbin/nginx
fi

NGINX_MAIN=""
if [ -x "$NGINX_BIN" ]; then
  NGINX_MAIN="$("$NGINX_BIN" -V 2>&1 | tr ' ' '\n' | sed -n 's/^--conf-path=//p' | head -1)"
fi
NGINX_MAIN="${NGINX_MAIN:-/etc/nginx/nginx.conf}"
NGINX_CONF_DIR="${NGINX_CONF_DIR:-$(detect_conf_dir_for "$NGINX_BIN" || true)}"
NGINX_CONF_DIR="${NGINX_CONF_DIR:-$(dirname "$NGINX_MAIN")/conf.d}"
NGINX_SITE="${NGINX_SITE:-$NGINX_CONF_DIR/dsh-pocket-relay.conf}"

if ! id "$RUN_USER" >/dev/null 2>&1; then
  warn "用户 $RUN_USER 不存在，改用 nobody"
  RUN_USER=nobody
fi

say "源目录   $SRC_ROOT"
say "安装到   $APP_DIR"
say "公网地址 https://${DOMAIN}${PORT:+:$PORT}"
say "nginx    ${NGINX_BIN} （站点配置 ${NGINX_SITE}）"

# ---------- 1. 代码 ----------
say "1/7 复制代码"
run mkdir -p "$APP_DIR/server" "$APP_DIR/lib" "$APP_DIR/lib/generated"
run cp -f "$SRC_ROOT/server/relay.mjs" "$APP_DIR/server/relay.mjs"
run cp -f "$SRC_ROOT/server/package.json" "$APP_DIR/server/package.json"
run cp -f "$SRC_ROOT/lib/relay-protocol.mjs" "$APP_DIR/lib/relay-protocol.mjs"
# 协议层静态 import 生成物：漏了这份，relay 启动就 ERR_MODULE_NOT_FOUND。
run cp -f "$SRC_ROOT/lib/generated/contracts.mjs" "$APP_DIR/lib/generated/contracts.mjs"

# ---------- 2. 依赖 ----------
say "2/7 安装依赖（ws）"
if [ "$DRY_RUN" = "1" ]; then
  printf '   [dry-run] cd %s/server && npm install --omit=dev --no-audit --no-fund\n' "$APP_DIR"
else
  ( cd "$APP_DIR/server" && npm install --omit=dev --no-audit --no-fund >/tmp/dsh-pocket-relay-npm.log 2>&1 ) \
    || { tail -20 /tmp/dsh-pocket-relay-npm.log; die "npm install 失败"; }
  [ -d "$APP_DIR/server/node_modules/ws" ] || die "ws 没装上（看 /tmp/dsh-pocket-relay-npm.log）"
fi

# ---------- 3. 密钥与配置 ----------
say "3/7 生成/保留注册密钥"
if [ -f "$ENV_FILE" ] && grep -q '^RELAY_SECRET=.\{32,\}' "$ENV_FILE"; then
  SECRET="$(grep '^RELAY_SECRET=' "$ENV_FILE" | head -1 | cut -d= -f2-)"
  say "   复用已有密钥（${#SECRET} 字符）"
else
  SECRET="$(openssl rand -base64 48 | tr -d '\n')"
  say "   新生成密钥（${#SECRET} 字符）"
fi

if [ "$DRY_RUN" = "1" ]; then
  printf '   [dry-run] 写 %s（RELAY_PUBLIC_HOST=%s:%s）\n' "$ENV_FILE" "$DOMAIN" "$PORT"
else
  umask 077
  cat > "$ENV_FILE" <<EOF
# 由 dsh-pocket setup.sh 生成/更新 $(date -Iseconds)
RELAY_SECRET=${SECRET}
RELAY_PUBLIC_HOST=${DOMAIN}:${PORT}
RELAY_BIND=127.0.0.1
RELAY_PORT_BUSY=${RELAY_PORT_BUSY}
RELAY_PORT_CONTROL=${RELAY_PORT_CONTROL}
RELAY_MAX_UPLOAD=${RELAY_MAX_UPLOAD}
EOF
  chmod 600 "$ENV_FILE"
fi

# ---------- 4. systemd ----------
say "4/7 安装 systemd 服务"
if [ "$DRY_RUN" = "1" ]; then
  printf '   [dry-run] 写 %s（User=%s, WorkingDirectory=%s/server）\n' "$UNIT_FILE" "$RUN_USER" "$APP_DIR"
else
  sed -e "s#^User=.*#User=${RUN_USER}#" \
      -e "s#^Group=.*#Group=${RUN_USER}#" \
      -e "s#^WorkingDirectory=.*#WorkingDirectory=${APP_DIR}/server#" \
      -e "s#^ExecStart=.*#ExecStart=${NODE_BIN} relay.mjs#" \
      "$SRC_ROOT/server/dsh-pocket-relay.service" > "$UNIT_FILE"
  # 服务里没有 Group 行时补一行，避免以 root 组运行
  grep -q '^Group=' "$UNIT_FILE" || sed -i "/^User=/a Group=${RUN_USER}" "$UNIT_FILE"
fi

# ---------- 5. nginx ----------
say "5/7 安装 nginx 站点"
if [ "$DRY_RUN" = "1" ]; then
  printf '   [dry-run] 写 %s（listen %s ssl, server_name %s）\n' "$NGINX_SITE" "$PORT" "$DOMAIN"
else
  sed -e "s#^\( *listen *\)[0-9]\+ ssl;#\1${PORT} ssl;#" \
      -e "s#^\( *listen *\[::\]:\)[0-9]\+ ssl;#\1${PORT} ssl;#" \
      -e "s#^\( *server_name *\)[^ ;]*#\1${DOMAIN}#" \
      -e "s#^\( *ssl_certificate \)[^;]*;#\1${CERT};#" \
      -e "s#^\( *ssl_certificate_key *\)[^;]*;#\1${KEY};#" \
      "$SRC_ROOT/server/nginx-pocket.conf" > "$NGINX_SITE"
  run mkdir -p /var/cache/nginx/dsh-pocket
  run chown -R "$RUN_USER":"$RUN_USER" /var/cache/nginx/dsh-pocket
fi

# ---------- 6. 起服务 ----------
say "6/7 启动服务"
if [ "$DRY_RUN" = "1" ]; then
  printf '   [dry-run] systemctl daemon-reload && systemctl enable --now dsh-pocket-relay && nginx -t && nginx -s reload\n'
else
  systemctl daemon-reload
  systemctl enable dsh-pocket-relay >/dev/null 2>&1 || true
  systemctl restart dsh-pocket-relay
  "$NGINX_BIN" -t
  "$NGINX_BIN" -s reload 2>/dev/null || systemctl reload nginx || "$NGINX_BIN" -s reload
  sleep 1
  if ! ss -ltn 2>/dev/null | grep -q ":${PORT}\b"; then
    warn "nginx 重载后 ${PORT} 端口仍然没人监听 —— 配置多半写到了另一个 nginx 的目录"
    echo "   正在跑的 nginx：$(ss -ltnpH 'sport = :443' 2>/dev/null | grep -o 'users:(.*' | head -1)"
    echo "   本次使用的二进制：${NGINX_BIN}"
    echo "   本次写入的站点：${NGINX_SITE}"
    echo "   排查：${NGINX_BIN} -T | grep -n 'dsh-pocket-relay' | head"
    echo "   手动指定重跑：NGINX_BIN=<在跑的二进制> NGINX_SITE=<它的站点目录>/dsh-pocket-relay.conf bash $0"
    die "站点没生效"
  fi
  echo "   监听：${PORT} ok"
fi

# ---------- 7. 自检 ----------
say "7/7 自检"
if [ "$DRY_RUN" = "1" ]; then
  echo '   [dry-run] 跳过自检'
else
  systemctl is-active --quiet dsh-pocket-relay && echo "   进程：running" || { journalctl -u dsh-pocket-relay -n 30 --no-pager; die "relay 没起来"; }
  ss -ltn 2>/dev/null | grep -q ":${RELAY_PORT_BUSY}" && echo "   监听：${RELAY_PORT_BUSY} ok" || warn "${RELAY_PORT_BUSY} 没在听"
  ss -ltn 2>/dev/null | grep -q ":${RELAY_PORT_CONTROL}" && echo "   监听：${RELAY_PORT_CONTROL} ok" || warn "${RELAY_PORT_CONTROL} 没在听"
  echo -n "   健康检查："
  curl -s --max-time 5 "http://127.0.0.1:${RELAY_PORT_BUSY}/_relay/health" || warn "健康检查失败"
  echo
fi

cat <<EOF

────────────────────────────────────────────────────────────
下一步（在 Mac 上的 dsh-pocket 设置页里填）：

  中转地址  wss://${DOMAIN}:${PORT}/_relay/connect
  中转密钥  ${SECRET}

  模式选「自建中转」→ 保存 → 点「开启公网访问」。
  成功后公网地址就是 https://${DOMAIN}:${PORT}/ —— 手机扫二维码直接进。

排错：
  journalctl -u dsh-pocket-relay -n 50 --no-pager     # 进程日志
  curl -s http://127.0.0.1:${RELAY_PORT_BUSY}/_relay/health         # 有没有隧道连上来
  tail -f /var/log/nginx/dsh-pocket.access.log        # 浏览器请求
────────────────────────────────────────────────────────────
EOF
