<h1 align="center"><img src="https://raw.githubusercontent.com/yekz/dsh-pocket-app/main/app/app-icon.svg" alt="DSH Pocket 图标" width="48" height="48" align="absmiddle"> dsh-pocket-relay</h1>

<p align="center">
  <a href="https://github.com/yekz/dsh-pocket-relay/actions/workflows/ci.yml"><img src="https://github.com/yekz/dsh-pocket-relay/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
</p>

> dsh-pocket 的自建中转服务端。部署在你自己的服务器上，把公网入口的流量经一条 WSS 隧道搬到用户电脑上的本机代理。

## 它做什么

本仓只是一个中转包，不参与用户认证。密码、cookie、请求鉴权都在用户电脑的本机代理完成。

- 公网入口走 nginx，TLS 在 nginx 终止；relay 的两个端口只绑 localhost。
- 用户电脑主动出站连 relay，不需要公网 IP，也不需要端口映射。
- 一台服务器可挂多台设备，每台设备有自己的子域与地址。
- relay 只做两件事：校验隧道注册密钥、清洗入站头。
- 注册密钥 32 字符以上，用 `timingSafeEqual` 比较；密钥校验失败只记 IP，不记密钥。
- 健康检查端点只回非标识字段。匿名的 `/healthz` 与 `/api/mobile/v1/health` 只回在线设备数与版本，不含设备标识；诊断接口需要密钥，匿名访问拿不到设备清单。

## 相关仓库

| 仓库 | 负责什么 | GitHub 页面 |
| --- | --- | --- |
| dsh-pocket-app | 桌面 Tauri 壳与 Android 原生壳：会话页、多电脑地址簿、分屏、工作区抽屉、通知 | [github.com/yekz/dsh-pocket-app](https://github.com/yekz/dsh-pocket-app) |
| dsh-pocket-plugin | DSH 宿主插件：设置页「手机访问」、本机代理、密码与限速、局域网与公网入口、移动端样式适配 | [github.com/yekz/dsh-pocket-plugin](https://github.com/yekz/dsh-pocket-plugin) |
| dsh-pocket-relay（本仓） | 自建中转服务端：公网流量转发、隧道注册密钥校验、nginx 与 systemd 部署脚本 | [github.com/yekz/dsh-pocket-relay](https://github.com/yekz/dsh-pocket-relay) |
| dsh-connect-credits | 积分与界面插件：汇总各连接器余额与积分、侧栏面板、输入框与会话页的样式收口 | [github.com/yekz/dsh-connect-credits](https://github.com/yekz/dsh-connect-credits) |

## 快速部署

在服务器上：

```sh
DOMAIN=<你的域名> bash server/setup.sh
```

或从本机一键上传并部署（脚本无执行位，用 `bash` 调用；`--run` 必须带 `DOMAIN`）：

```sh
DOMAIN=relay.example.com bash tools/deploy-relay.sh --host user@your-server.example.com --key ~/.ssh/relay.pem --run
```

需要 Node 22 以上。部署细节、环境变量与 nginx/systemd 配置见 [server/README.md](server/README.md)。

## 安全边界

- 中继运营者能看到请求行、请求头与正文。请把中继当完全可信第三方，不要放在不可信服务器上。
- 自建服务器只是把运营者变成你自己。服务器被攻陷时，攻击者同样能读到请求行、请求头与正文。若不接受这个前提，需要改用不经过中转的 Tailcat 打洞直连。
- 公开模板不含真实 IP、域名、邮箱或证书路径，示例统一 `example.com`。
- 不要关闭 TLS。控制口注册密钥在首帧发送，公网链路必须 WSS。
- `RELAY_FORCE_UPGRADE=1` 才拒绝过旧的插件客户端，默认只给升级提示。该变量不在 `setup.sh` 生成的 env 文件里，需要手工加。

## 目录

| 路径 | 作用 |
| --- | --- |
| `server/relay.mjs` | relay 进程 |
| `server/nginx-pocket.conf` | 公网入口与 TLS |
| `server/setup.sh` | 服务器安装脚本 |
| `server/dsh-pocket-relay.service` | systemd 单元 |
| `lib/relay-protocol.mjs` | 线协议 |
| `tools/deploy-relay.sh` | 从本机部署 |
| `test/` | 服务端与协议测试 |

## 版本

本仓版本写在 `server/package.json`，声明 `dshPocket.minPlugin`（能接受的插件最低版本）。

版本契约是双向的：插件仓 `package.json` 声明 `dshPocket.minRelay`（能接受的中转最低版本），App 仓 `app/package.json` 声明 `dshPocket.minPlugin`。改了不兼容的协议，要提升**对端**仓清单里的最低要求，而不是改本仓版本来对齐。

发布顺序：先发插件，等旧客户端比例降下来，再升级 relay。

## License

GPL-2.0（本仓尚无 LICENSE 文件与 package.json license 字段，待补）。
