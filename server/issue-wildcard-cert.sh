#!/bin/bash
# 给设备子域签一张通配证书：*.<DOMAIN>
#
# 为什么要 root：acme.sh 装在 /root/.acme.sh（普通用户无权执行），签完要写
# /etc/nginx/ssl（root 600）。
#
# 用法（在服务器上，root）：
#   DOMAIN=relay.example.com bash /path/to/dsh-pocket-deploy/server/issue-wildcard-cert.sh
#
# 关键点：
#   * 必须 --server letsencrypt —— acme.sh 新版本默认用 ZeroSSL，未注册账户会报
#     "Please update your account with an email address first."。
#   * 泛域名（*.xxx）只能 DNS-01，所以必须能读阿里云 DNS 凭据（acme.sh 里保存的
#     dns_ali 凭据会自动续期）。
set -euo pipefail

DOMAIN="${DOMAIN:-}"
ACME="${ACME:-/root/.acme.sh/acme.sh}"
EMAIL="${EMAIL:-admin@example.com}"
OUT_DIR="/etc/nginx/ssl/${DOMAIN}"

[ -n "$DOMAIN" ] || { echo "请用 DOMAIN=<你的域名> 指定要签的域名（例如 DOMAIN=relay.example.com）"; exit 1; }
[ -x "$ACME" ] || { echo "找不到 acme.sh：$ACME"; exit 1; }

# 凭据自检：acme.sh 的 dns_ali 读 SAVED_Ali_Key / Ali_Secret
if ! grep -qs "SAVED_Ali_Key\|SAVED_Ali_Secret" /root/.acme.sh/account.conf; then
  echo "⚠️  /root/.acme.sh/account.conf 里没找到阿里云 DNS 凭据（SAVED_Ali_Key）"
  echo "    先补一次，或把现有证书的签发环境变量导出后重跑："
  echo "    export Ali_Key=xxx Ali_Secret=yyy"
fi

echo "[1/3] 签发 *.${DOMAIN}（DNS-01，Let's Encrypt）"
"$ACME" --issue --server letsencrypt -m "$EMAIL" \
  --dns dns_ali -d "*.${DOMAIN}" -d "${DOMAIN}" \
  --keylength ec-256 --force

echo "[2/3] 安装到 ${OUT_DIR}"
install -d -m 700 "$OUT_DIR"
"$ACME" --install-cert -d "*.${DOMAIN}" --ecc \
  --key-file "${OUT_DIR}/key.pem" \
  --fullchain-file "${OUT_DIR}/fullchain.pem" \
  --reloadcmd "systemctl reload nginx"
chmod 600 "${OUT_DIR}"/*.pem

echo "[3/3] 完成"
openssl x509 -in "${OUT_DIR}/fullchain.pem" -noout -subject -enddate -ext subjectAltName
echo
echo "接下来（不需要 root）："
echo "  1) nginx 站点改用 /etc/nginx/ssl/${DOMAIN}/ 这张证书，server_name 加 *.${DOMAIN}"
echo "  2) relay.env 里 RELAY_DEVICE_DOMAIN=${DOMAIN}"
