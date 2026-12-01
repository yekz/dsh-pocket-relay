<h1 align="center"><img src="https://raw.githubusercontent.com/yekz/dsh-pocket-app/main/app/app-icon.svg" alt="DSH Pocket 图标" width="48" height="48" align="absmiddle"> dsh-pocket-relay</h1>

> dsh-pocket 的自建中转服务端。部署在你自己的服务器上，把公网 HTTPS/WSS 流量搬到用户电脑上的插件。

## 功能亮点

- **安卓端**：原生渲染完整的 DSH 会话流式输出；绝大多数工具调用配有专属原生工具卡，而非网页套壳。工作流任务、子代理与目标进度可视化，运行状态一目了然。
- **macOS / Windows 端**：统一管理多台电脑。支持一键分屏并排显示，也可一键自动自适应切分窗口，同时呈现所有进行中的会话。

**手机端**

<p align="center">
  <img src="docs/assets/screenshots/mobile-task-tree.webp" alt="手机端任务树" width="240">
  <img src="docs/assets/screenshots/mobile-diff.webp" alt="手机端差异统计" width="240">
  <img src="docs/assets/screenshots/mobile-unread.webp" alt="手机端会话未读状态" width="240">
</p>

<p align="center">
  <img src="docs/assets/screenshots/mobile-theme-colors.webp" alt="手机端主题色" width="240">
  <img src="docs/assets/screenshots/mobile-repo-audit.webp" alt="手机端四仓文档核查" width="240">
  <img src="docs/assets/screenshots/mobile-context-stats.webp" alt="手机端上下文与会话统计" width="240">
</p>

<p align="center">
  <img src="docs/assets/screenshots/mobile-model-picker.webp" alt="手机端模型选择" width="240">
  <img src="docs/assets/screenshots/mobile-workspaces.webp" alt="手机端工作区抽屉" width="240">
</p>

**桌面端**

<p align="center">
  <img src="docs/assets/screenshots/desktop-split-screen.webp" alt="桌面端多机分屏" width="100%">
</p>

<p align="center">
  <img src="docs/assets/screenshots/desktop-dashboard.webp" alt="桌面端会话全览" width="100%">
  <img src="docs/assets/screenshots/desktop-session.webp" alt="桌面端会话页" width="100%">
</p>

中继只搬字节，不参与用户认证。密码、cookie、请求鉴权都在用户电脑的本机代理完成。

## 相关仓库

| 仓库 | 负责什么 | GitHub 页面 |
| --- | --- | --- |
| dsh-pocket-app | 桌面 Tauri 壳与 Android 原生壳：会话页、多电脑地址簿、内网优先与自动回切、工作区抽屉、通知 | [github.com/yekz/dsh-pocket-app](https://github.com/yekz/dsh-pocket-app) |
| dsh-pocket-plugin | DSH 宿主插件：设置页「手机访问」、本机代理、密码与限速、局域网与公网入口、移动端样式适配 | [github.com/yekz/dsh-pocket-plugin](https://github.com/yekz/dsh-pocket-plugin) |
| dsh-pocket-relay（本仓） | 自建中转服务端：公网 HTTPS/WSS 转发、注册鉴权、nginx 与 systemd 部署脚本 | [github.com/yekz/dsh-pocket-relay](https://github.com/yekz/dsh-pocket-relay) |
| dsh-connect-credits | 积分与界面插件：汇总各连接器余额与积分、侧栏胶囊、输入框与会话页的样式收口 | [github.com/yekz/dsh-connect-credits](https://github.com/yekz/dsh-connect-credits) |
## 它做什么

- 公网入口走 nginx，TLS 在 nginx 终止；relay 的两个端口只绑 localhost。
- 用户电脑主动出站连 relay，不需要公网 IP，也不需要端口映射。
- 一台服务器可挂多台设备，每台设备有自己的子域与地址。
- 健康端点只回非标识字段；诊断接口需要密钥，匿名访问拿不到设备清单。
- 注册密钥 32 字符以上，用 `timingSafeEqual` 比较；失败只记 IP，不记密钥。

## 快速部署

在服务器上：

```sh
DOMAIN=<你的域名> bash server/setup.sh
```

或从本机一键上传并部署：

```sh
./tools/deploy-relay.sh --host user@your-server.example.com --key ~/.ssh/relay.pem --run
```

需要 Node 22 以上。部署细节、环境变量与 nginx/systemd 配置见 [server/README.md](server/README.md)。

## 安全边界

- 中继运营者能看到请求行、请求头与正文。请把中继当完全可信第三方，不要放在不可信服务器上。
- 自建服务器只是把运营者变成你自己。服务器被攻陷时，攻击者同样能读到请求行、请求头与正文。若不接受这个前提，需要端到端加密，或改用 Tailcat 密文通道。
- 公开模板不含真实 IP、域名、邮箱或证书路径，示例统一 `example.com`。
- 不要关闭 TLS。控制口注册密钥在首帧发送，公网链路必须 WSS。
- `RELAY_FORCE_UPGRADE=1` 才拒绝过旧的插件客户端，默认只给升级提示。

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

本仓自己管版本，写在 `server/package.json`。它声明 `dshPocket.minPlugin`，即能接受的插件最低版本。

发布顺序：先发插件，等旧客户端比例降下来，再升级 relay。

## License

GPL-2.0。
