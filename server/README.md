# dsh-pocket 自建中转（服务端）

把你的服务器当成 dsh-pocket 的公网入口，提供固定域名与可控带宽的公网访问。

```
手机/浏览器 ──https──▶ 你的服务器 nginx ──http──▶ relay:8790 ──┐
                                                              ├─(一条出站长连接)─▶ Mac 上的 dsh-pocket ──▶ 127.0.0.1:3081
Mac 上的 dsh-pocket ────wss──────────────────────▶ relay:8791 ─┘
```

- **认证不在这里。** PIN、cookie、`Host → loopback` 改写、页内 polyfill 注入全部由 Mac 侧的 `lib/proxy.mjs` 完成；relay 只搬字节。
- **relay 只做两件事**：校验隧道注册密钥；清洗入站头（重建 `Host`、只认 nginx 给的 `X-Real-IP`、丢逐跳头、拒绝 CL+TE 冲突）。
- 协议与 dsh-mobile-plugin 的 v2 二进制帧一致（`lib/relay-protocol.mjs`），数据通道不 base64，7.7MB 的首屏不会被撑大。
- 协议层静态 import `lib/generated/contracts.mjs`。部署时必须和 `lib/relay-protocol.mjs` 一起上传，`setup.sh` 与 `tools/deploy-relay.sh` 已包含这份文件。

## 资源占用（2 核 2G 单机实测/推算）

| 项 | 量 |
|---|---|
| 常驻内存 | Node + ws 实测 RSS ≈ 57MB；含协议缓冲峰值按 ≤130MB 估 |
| systemd 上限 | `MemoryMax=256M`（超了重启比拖死 ECS 好） |
| CPU | 纯转发几乎为 0；gzip 由 Mac 侧/DSH 完成，本机只做 nginx 磁盘缓存 |
| 端口 | 只监听 `127.0.0.1:8790`（业务）与 `127.0.0.1:8791`（控制），安全组**不要**放开 |
| 磁盘 | nginx 缓存上限 1GB（`proxy_cache_path`），可回收 |

## 部署（一条命令）

服务器上要有：Node ≥22、nginx 1.24+、能 root 操作。代码传上去之后跑一个脚本就装完：

```bash
# 在 Mac 上（本机 → 服务器）；--host 是你自己的 SSH 登录地址
./tools/deploy-relay.sh --host user@your-server.example.com --key ~/.ssh/relay.pem        # 只上传
DOMAIN=relay.example.com ./tools/deploy-relay.sh --host user@your-server.example.com \
  --key ~/.ssh/relay.pem --run                                                          # 上传并远端安装

# 或者代码已经手工传上去了，在服务器上直接跑
sudo DOMAIN=relay.example.com bash /root/dsh-pocket-deploy/server/setup.sh
```

脚本做七件事：复制代码（含 `lib/generated/contracts.mjs`）→ `npm install --omit=dev` →
生成/复用注册密钥 → 写 `/etc/dsh-pocket-relay.env` 与 systemd unit → 写 nginx 站点
（自动识别宝塔的 `/www/server/panel/vhost/nginx/`）→ 重启并自检 → 打印要填进设置页的地址和密钥。

`DRY_RUN=1 DOMAIN=relay.example.com bash server/setup.sh` 只打印将要做什么，不动系统。
`DOMAIN` 必填，其余可覆盖的变量：`PORT`、`APP_DIR`、`RUN_USER`、`CERT`、`KEY`。

## 手工部署

```bash
# 0. 代码（保持 lib/ 与 server/ 的相对位置，relay 要 import ../lib/relay-protocol.mjs
#    与 ../lib/generated/contracts.mjs）
rsync -av --relative lib/relay-protocol.mjs lib/generated/contracts.mjs server/ www@<your-host>:/www/wwwroot/dsh-pocket-relay/
ssh www@<your-host> 'cd /www/wwwroot/dsh-pocket-relay/server && npm ci --omit=dev'

# 1. 注册密钥（同时填进 /etc/dsh-pocket-relay.env 和 Mac 设置页）
openssl rand -base64 48

# 2. 配置
sudo cp server/dsh-pocket-relay.env.example /etc/dsh-pocket-relay.env
sudo chmod 600 /etc/dsh-pocket-relay.env && sudo vi /etc/dsh-pocket-relay.env

# 3. 进程
sudo cp server/dsh-pocket-relay.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now dsh-pocket-relay
journalctl -u dsh-pocket-relay -n 30 --no-pager

# 4. nginx
sudo cp server/nginx-pocket.conf /etc/nginx/conf.d/dsh-pocket-relay.conf
sudo vi /etc/nginx/conf.d/dsh-pocket-relay.conf   # 换成你的域名与证书路径
sudo mkdir -p /var/cache/nginx/dsh-pocket && sudo chown www:www /var/cache/nginx/dsh-pocket
sudo nginx -t && sudo systemctl reload nginx
```

环境变量说明见 `dsh-pocket-relay.env.example`，最关键的两个：

- `RELAY_SECRET`：≥32 字符，与 Mac 设置页里填的密钥必须一模一样
- `RELAY_PUBLIC_HOST`：浏览器实际访问的域名。relay 用它**强制重建** `Host` 头——写错会导致 Mac 侧把公网请求当成内网请求（或反过来）

## 验收

```bash
# 进程活着、端口在听
systemctl is-active dsh-pocket-relay
ss -ltnp | grep -E '8790|8791'

# 健康检查（只在服务器本机可用；nginx 对公网是 deny all）
curl -s http://127.0.0.1:8790/_relay/health     # {"ok":true,"uptimeSec":123}

# 隧道是否连上：看进程日志里的 tunnel registered
journalctl -u dsh-pocket-relay -n 20 --no-pager | grep 'tunnel registered'

# 公网：Mac 未连上 → 503 且文案可读；连上后 → 200 或 PIN 页 401
curl -si https://relay.example.com:8443/ | head -5

# 证书与 TLS
curl -sSv https://relay.example.com:8443/ 2>&1 | grep -E 'SSL certificate verify|subject:'
```

`/_relay/health` 只回 `ok` 与 `uptimeSec`：设备名、实例号、子域、公网地址、流数量都不在匿名响应里。
排查隧道情况看进程日志，或者用带密钥的隧道客户端日志。

Mac 侧：设置页 → 手机访问 → 公网模式选「自建中转」，地址填 `wss://relay.example.com:8443/_relay/connect`，密钥粘贴第 1 步生成的值，开启后二维码里的公网地址就变成你的域名。

## 常见问题

| 现象 | 原因 / 处理 |
|---|---|
| `relay.mjs` 启动即退出，日志说缺 `RELAY_PUBLIC_HOST` / `RELAY_SECRET` | env 文件没被读到：检查 `EnvironmentFile=/etc/dsh-pocket-relay.env` 与文件权限 |
| `relay.mjs` 报 `ERR_MODULE_NOT_FOUND: lib/generated/contracts.mjs` | 上传清单漏了生成物：用 `setup.sh` 或 `tools/deploy-relay.sh` 重新部署（两者都带这份文件） |
| 公网一直 503 | Mac 侧隧道没连上：看 `journalctl -u dsh-pocket-relay` 有没有 `tunnel registered`；再确认 Mac 设置页密钥与 `RELAY_SECRET` 一致 |
| Mac 侧报 `被拒绝（code=1008）` | 密钥不一致（或少于 32 字符） |
| Mac 侧日志 `replaced by another connection` 后不再重连 | 同一个 instanceId 有两个进程在连（旧的没退出）。这是设计行为：避免了两个进程互相顶替的无限拉锯。杀掉旧进程即可 |
| 手机端白屏但状态 200 | `proxy_buffering off` 没生效（SSE / WS 被缓冲），检查是否只把配置加在了静态资源 location |
| 首屏还是很慢 | 静态资源没命中缓存：`curl -I https://<你的域名>/assets/xxx.js` 看 `X-Relay-Cache`；MISS 说明 `proxy_cache` 没挂上，或缓存键里的 cookie 每次都在变（PIN 轮换） |
| 电脑上有多个 DSH 实例 | 现在按 `instanceId` 登记、按 `Host` 选隧道：单隧道时全部流量给它；多隧道各用各自的设备子域，主域名只回一条通用 503（不列设备） |

## 与 Tailcat 直连的关系

Tailcat 是另一条公网路径：手机与本机打洞直连，流量不经过中转服务器。开关、配对与吊销都在设置页。自建中转不替换它，只是多了一条更可控的路：

- 想让两台设备直接通信：`Tailcat`
- 已有服务器、想要稳定带宽与自己的域名：`self`

## 本机自测

```bash
# 协议单测 + 端到端（真起 relay 进程 + 假上游 + 真隧道客户端）
node --test --test-timeout=40000 test/relay-protocol.test.js
node --test --test-timeout=40000 test/relay-e2e.test.js

# 只想手工过一遍：
RELAY_BIND=127.0.0.1 RELAY_PUBLIC_HOST=localhost RELAY_SECRET=$(printf 'k%.0s' {1..48}) \
  node server/relay.mjs
```

## 和别的站点共用同一个域名时

如果这台服务器的 443 已经被别的站点占着（分发站、管理后台），**不要**再另建一个
`server_name` 相同的 conf 文件（nginx 同一端口不允许同名 server）。做法是把
`nginx-pocket.conf` 里那个 `listen 8443 ssl http2` 的 server 块**并进那个站点已有的配置**，并注意两点：

- `map` / `log_format` / `proxy_cache_path` 是 http 上下文，放在文件顶部即可（conf.d 被 include 在 http 里）
- `proxy_cache_path` 的目录要让 worker 用户（常见是 `nginx`）可写

另外：上游对静态资源给的是 `Cache-Control: no-cache` + `Set-Cookie`，nginx 默认因此
拒绝缓存（每个请求都回源）。中转的 assets/plugins location 里必须加

    proxy_ignore_headers Cache-Control Expires Set-Cookie Vary;

才会真的命中缓存（观察响应头 `x-relay-cache: HIT`）。

## 多台设备：每台一个子域

一台中转可以挂多台机器。每台注册后由 relay 按 `instanceId` 派生一个固定子域
（`sha256(instanceId)` 前 10 位，加 `d` 前缀），例如：

```
https://d0438e6bf4e.relay.example.com:8443/
```

- **自动**：不用编号、不用手工分配，连接即得。
- **唯一**：不同机器 `instanceId` 不同 → 子域不同。
- **持久**：`instanceId` 存在 `~/.dsh/dsh-pocket/settings.json`，同一个实例永远是同一个地址。
- 用主域名访问时，只有一台在线就用那台；多台在线会返回 503，但只给通用文案，不列设备名与地址。

子域后缀由 `RELAY_DEVICE_DOMAIN` 决定（默认 = `RELAY_PUBLIC_HOST` 的域名）。
**改后缀 = 需要一张覆盖 `*.<后缀>` 的证书**，泛域名必须 DNS-01：

```bash
# 1) root 签发（acme.sh 在 /root/.acme.sh）
DOMAIN=relay.example.com bash server/issue-wildcard-cert.sh

# 2) nginx：证书换成 /etc/nginx/ssl/relay.example.com/，
#    server_name 加 *.relay.example.com
```
