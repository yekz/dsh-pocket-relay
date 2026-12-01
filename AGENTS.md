# AGENTS.md — dsh-pocket-relay

## 关联仓

四个仓从同一项目拆出，各自独立发版。跨仓改动先到对应仓核对，不在本仓改别人的代码。

| 仓 | 职责 | 本地路径 | GitHub 页面 |
| --- | --- | --- | --- |
| dsh-pocket-app | 桌面 Tauri 壳 / Android 原生壳 | `E:\projects\dsh-pocket` | https://github.com/yekz/dsh-pocket-app |
| dsh-pocket-plugin | DSH 宿主插件、设置页、代理 | `E:\projects\dsh-pocket-plugin` | https://github.com/yekz/dsh-pocket-plugin |
| **dsh-pocket-relay（本仓）** | 自建中转服务端 | `E:\projects\dsh-pocket-relay` | https://github.com/yekz/dsh-pocket-relay |
| dsh-connect-credits | 积分与界面样式插件 | `E:\projects\dsh-connect-credits` | https://github.com/yekz/dsh-connect-credits |


本仓是 dsh-pocket 的自建中转服务端，独立部署在服务器上。只负责把公网 HTTPS/WSS 流量搬到用户电脑上的插件，不参与用户认证。

## 目录

- `server/relay.mjs`：relay 进程，业务口与控制口只绑 loopback。
- `server/nginx-pocket.conf`：公网入口，TLS 在这里终止。
- `server/setup.sh`：服务器安装脚本，幂等，密钥只在本地生成。
- `tools/deploy-relay.sh`：从本机上传代码并调用 setup.sh。
- `lib/`：线协议常量与头处理，事实源是生成的 `lib/generated/contracts.mjs`。
- `test/`：本仓只放服务端与协议守卫。插件侧守卫不得迁入。

## 铁律

1. 先读再写。改动超过两个文件或涉及认证、隧道、部署流程，先列步骤与验证方式。
2. 测试先红。修 bug 先补会失败的 node:test 用例，再改实现转绿。
3. 生成物禁手改。`lib/generated/contracts.mjs` 由上游协议包生成，改事实只改上游契约。
4. 不新增免认证入口。健康端点只回非标识字段；诊断接口必须带密钥。
5. 公开模板不留真实 IP、域名、邮箱、证书路径。示例统一 example.com。
6. 测试与文档随代码走。本仓测试不得读取插件仓文件，README 只引用本仓路径。
7. `npm test` 全绿才提交。提交前 `git status` 核对，明确路径 add 与 commit。

## 版本

本仓自己管版本号，写在 `server/package.json`。它声明 `dshPocket.minPlugin`，作为 relay 能接受的插件最低版本。改了不兼容的协议，就提高插件仓清单里的 `minRelay`，不要改这里的版本来对齐。

## 部署

```sh
DOMAIN=<你的域名> bash server/setup.sh
```

或从本机：

```sh
./tools/deploy-relay.sh --host user@your-server.example.com --run
```

## 发版

本仓独立发版。发布顺序：先发插件，等旧客户端比例降下来，再升级 relay。
