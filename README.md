# SIWC_GPT / SIWC Gateway

SIWC（Sign in with ChatGPT）和 Codex OAuth 账号可以接入同一个 OpenAI 兼容网关。提供 Web 管理页、账号状态与续期、模型列表、Chat Completions 和 Responses 接口。另有可选的 HTTP CONNECT 代理，**运行网关不需要启动代理**。

默认 HTTP/SSE 只用 Python 3.10+ 标准库；可选的 [WebSocket 增量模式](docs/websocket.md) 另需 `requirements-ws.txt`。这不是官方 OpenAI API，实现依赖上游接口，模型及功能以账号实际权限和上游响应为准。只接入自己有权使用的账号，并遵守上游条款与限制。

## 本地启动

```sh
git clone https://github.com/SomeTestZero/SIWC_GPT.git
cd SIWC_GPT
python3 siwc_gateway.py serve
```

Windows 可把下文的 `python3` 换成 `py -3` 或 `python`。默认只监听本机：

- 管理页：<http://127.0.0.1:8318/>
- 健康检查：`curl -fsS http://127.0.0.1:8318/health`，不需要账号或密钥。
- API Base URL：`http://127.0.0.1:8318/v1`。密钥见下节。

不要把网关或代理暴露到公网；远程使用时建议走 SSH 转发或有访问控制的私网。

## 获取网关 API Key

首次运行 `serve` 会自动生成网关密钥。另开一个终端，在网关所在主机上，以运行服务的用户从项目目录执行：

```sh
python3 siwc_gateway.py key
```

`key` 只把已保存的密钥输出到标准输出，不发起网络请求，也不要求已接入账号。如果使用了自定义数据目录，执行命令时需设置与服务相同的 `SIWC_DATA_DIR`，例如 `SIWC_DATA_DIR=/path/to/siwc-data python3 siwc_gateway.py key`。如果找不到状态文件，请确认数据目录或先启动一次网关。

在 POSIX shell 脚本中，可以把输出直接传给支持以下环境变量的客户端：

```sh
OPENAI_API_KEY="$(python3 siwc_gateway.py key)" || exit 1
export OPENAI_API_KEY
export OPENAI_BASE_URL="http://127.0.0.1:8318/v1"
```

API 请求使用 `Authorization: Bearer <网关密钥>`。这不是 OpenAI 官方 API Key，同一个网关密钥也能管理账号；只交给信任的客户端。不要把密钥放进 URL、日志或 Git，也不要在开启 `set -x` 时运行取值脚本。

## 接入账号

1. 在管理页输入网关密钥，选择 **SIWC** 或 **Codex OAuth**，点击生成授权链接。
2. 在自己的浏览器里完成授权。SIWC 回调到 `http://127.0.0.1:1455/auth/callback`，Codex 回调到 `http://localhost:1455/auth/callback`；这里没有回调服务器，浏览器报无法连接是预期的。将完整回调地址粘贴到管理页提交，不要分享给他人。
3. 在账号池确认类型与状态。授权链接有效期为 15 分钟，仅能使用一次。

也可以用 CLI：`login-new`（默认 SIWC）、`login-new --type codex`、`login-submit`、`import`、`status`、`refresh`、`remove`，具体参数见 `python3 siwc_gateway.py --help`。从已有 JSON 导入时，`access_token` 和 `refresh_token` 可以在顶层或放入 `tokens` 对象内；SIWC 还需该账号签发的 `client_id`，Codex 则需要包含 `chatgpt_account_id` 的 `id_token`。网关更新自己的状态文件，不会回写导入源文件。

批量接入用 `tools/siwc_add_accounts.py`（`--type siwc|codex`）：在网关主机上以 Playwright Docker 镜像自动完成登录、TOTP/邮箱验证码与回调提交，每账号使用全新浏览器上下文以规避上游设备数限制。账号文件格式（`email----密码----TOTP密钥[----邮箱取码URL]`）、运行示例与上游缓存结论见 `docs/account-automation.md`；凭证文件放在仓库外。

| 端点 | 用途 |
| --- | --- |
| `GET /v1/models` | 去重后的账号模型目录；受 TTL 约束刷新上游；回退目录不代表每个账号都有相应权限 |
| `GET /v1/capabilities?model=gpt-6.3-astra` | 仅查缓存，分别返回 Codex/SIWC 的声明与来源，不发起推理或刷新 |
| `GET /v1/responses`（Upgrade） | 可选 WebSocket，需 Bearer 鉴权；一个连接一个会话、一次只执行一个响应 |
| `POST /v1/responses/compact` | 透传非流式 JSON 压缩请求并校验返回的压缩窗口；上游需支持 |
| `POST /v1/chat/completions` | Chat Completions，支持流式、非流式及工具调用 |
| `POST /v1/responses` | Responses 转发；发往上游时使用 SSE 且设置 `store:false` |
| `GET /status`、`GET /admin/status` | 账号状态及管理页数据 |

### 查看网关和每个账号的 Token 用量

管理页顶部「Token 用量与提示缓存」默认按账号列出累计用量，第一行是网关合计。可切换到近 5 小时，按总量、输入、输出、缓存等排序，也可按账号类型、请求模型、缓存命中情况、传输通道、服务档位或会话续轮分组。**各分组是同一批响应的不同视角，不要跨组相加。**

- **累计**：从启用统计后的首个响应开始，重启保留，不回填历史。只将分组计数和起始时间写入数据目录的 `token_usage.json`，不记录提示词、会话标识、响应正文或凭证。删除账号后保留匿名合计，复用本地账号 ID 不继承原用量。文件读写异常会在管理页提示；启动时文件不可读则只在内存统计，不覆盖原文件。
- **近 5 小时**：本进程最近 300 个分钟桶，重启清零。同号续轮、换号后首轮按同一会话和模型的相邻完成响应判断；首次、无会话、独立压缩及历史已淘汰归入无对照。只保留有限的常见模型标识，其余归入其他模型。
- **总 Token** = 输入 + 输出。命中缓存是输入的子集，推理是输出的子集，均不重复相加。按上游终态统计 Chat、Responses、独立压缩和 WS（含 incomplete），失败或未取得结果不计入。明细不全时优先用有效的上游总数，否则只加已知部分；无用量的响应只计次数，缺失值显示为「—」而非 0。统计不是账单，也不能反推订阅剩余额度。
- **缓存命中率** = `Σcached_tokens / Σmeasured_input_tokens`，只用上游提供有效缓存明细的输入进行加权。例：某次输入 1000、命中 800，另一次输入 500 但无明细，命中率是 80%，未缓存输入 200，未知输入 500。按响应分类时，读取至少 1 个缓存 token 算有命中，明确为 0 算零命中，缺报单列。WS 增量节省上传，不代表只消耗新增 token。

鉴权后的 `GET /admin/status` 返回 `usage_total`（累计）和 `usage_5h`。两者的 `overall.total` 为网关合计，`accounts[账号 ID]` 为单号统计，`providers`、`models`、`cache`、`channels`、`tiers` 为分类统计。各行包含已上报的 `total_tokens`、`input_tokens`、`output_tokens`、`reasoning_tokens`、`cached_tokens`、`uncached_tokens`、`unreported_input_tokens` 和 `cache_hit_percent` 等。`usage_reports / responses` 表示有用量的响应数 / 全部响应数，`cache_hits / cache_reports` 表示命中次数 / 有缓存明细的响应数。

### 查看上游订阅额度

「额度使用情况」按账号列出 **5 小时和 7 天的已用 / 额度**（如 73% / 100%）、重置倒计时、Credits、状态与最近探测时间。进度条表示已用比例。可按已用量、最早重置或未缓存输入排序，点账号跳到管理卡片。页面自动刷新只读取网关快照；行内「刷新」才单独探测该账号。Codex 的额度探测若持续返回 401，可在账号卡片强制续期后再探测；不代表余额为零。

- 两窗口分别对有效快照等权平均，含冷却、停用账号，不是可共享的总额。按上游窗口时长识别周额度；过了重置时间或两次探测间隔的数值不计入。未提供、探测失败和真实的 0% 分开显示。百分比有取整，能否继续用还看上游的明确限制。
- Pi 的 Fast 请求发送 `service_tier=priority`。网关对比请求与终态回报，缺报不推定为 Fast。`priority → default` 表示上游回报标准档，不是双倍扣额的证据。实际倍率看[订阅档位说明](https://learn.chatgpt.com/docs/pricing#speed-multipliers)，不要用公开 API 价格反推订阅百分比。

### Pi 与会话路由

可选的 [Astra 扩展与验证指南](docs/astra-native.md) 包含本地续跑、实验性原生推理、媒体输入、托管工具、按通道探测和回滚说明。扩展默认不改变推理档位。要禁止 Astra 推理回退 HTTP，可用 `/astra-ws only` 或个人配置 `"ws": "only"`；[断线续收与限制](docs/websocket.md#ws-only-如何恢复)。部署前请阅读[离线审计报告](docs/astra-audit.md)。

- 三个推理端点均支持 `X-SIWC-Upstream: codex` 或 `siwc`；省略时保持原路由。指定后只在该类型内选账号，首次指定时优先复用兼容且健康的自动绑定，后续使用独立会话绑定，**不是锁定到某一个账号**。未知或重复值返回 400。该头不转发给上游。
- 探测工具另带 `X-SIWC-Single-Attempt: 1`：只允许明确指定通道的非流式 Responses，不绑定会话，不做上游重试或换号重放。此限制不是普通 Pi 会话的重试策略。

Pi 自定义提供商的 `baseUrl` 应以 `/v1` 结尾。对支持推理的 GPT 模型使用 `"api": "openai-responses"` 和 `"reasoning": true`，按模型配置推理档位。Pi 会请求推理摘要并在工具调用后回传加密推理状态。上游不保证每次都返回摘要；换账号或模型时也可能丢弃之前的推理状态。可在 Pi 的 `settings.json` 里合并 `"notices": {"reasoningDrops": true}` 查看上游报告的丢弃提示。

- Chat 和 Responses 都优先用请求体里的 `prompt_cache_key` 标识会话；也接受 `session-id`、`session_id`、`x-session-id` 请求头。Pi 将长键截为 64 个字符时，网关优先用匹配前缀的完整会话头。每个会话应使用不同的稳定值，单次请求 ID 不参与路由。
- **保留老会话，分散新会话**：老会话优先复用健康的绑定，即使 Codex 恢复也不主动切走 SIWC 会话。自动路由的新会话先选可用 Codex，全部不可用才回退 SIWC。没有会话标识时仍沿用全局 Codex 优先、同类型内粘性复用的策略。
- **分配顺序**：同类型优先空闲账号，依次比较正在推理的请求数、活跃会话数（越少越好）、Codex 额度和最近使用时间（越早越好）。额度先比较 5 小时、7 天两窗口中较高的已用百分比，再比较 5 小时、7 天各自的用量。只参考未过重置时间的窗口；超过两次探测间隔的快照不用于排序，未知额度不按满额可用处理。不会为均衡负载主动迁移健康会话，也不保证独占账号。
- **活跃与绑定分开统计**：管理页及 `/status`、`/admin/status` 按账号显示活跃会话 `active_sessions`、绑定合计 `bound_sessions` 和推理中请求 `in_flight`。近期 5 分钟内使用或仍在推理的会话算活跃；HTTP 和每轮 WS（含增量）都会更新，空闲连接不算推理中。同一会话在同一账号上的自动与显式绑定分别保留，但统计时去重。无会话键的请求仅计入推理中。
- 绑定和负载只保存在当前网关进程内存中，不记录会话原文。绑定空闲 24 小时过期，最多 4096 条，超限先淘汰最久未用的绑定。服务重启后重新分配。账号被删除、禁用、等待重新登录或冷却时不再路由给它。
- HTTP 和 WS 都会参考 Codex 缓存的额度快照。跳过已用尽的窗口，只有特定模型不可用时只对该模型生效；有明确恢复时间就等到该时间，缺失时按一次探测间隔处理。已用 97% 不会主动换走仍可用的绑定。上游 429 优先参考 `Retry-After` 和错误中的恢复时间；无时间提示时，明确的用量耗尽默认冷却 10 分钟，普通限流默认 60 秒。
- Chat 转换会透传显式提供的 `prompt_cache_key`、`prompt_cache_retention`、`prompt_cache_options`，具体支持看上游；不自动延长缓存或更改 Codex 的稳定 `session_id`。
- HTTP 收到明确限流、额度耗尽或鉴权拒绝时仍可按原策略换号。网络异常、超时、上游 5xx 或一般参数错误不会在网关内跨账号重发；客户端可能另有重试。Responses 流式转发保留原始 SSE 字节，流中失败网关不重放，非额度错误不再迁移有会话标识的健康绑定。使用 [Pi WebSocket](docs/websocket.md#传输边界) 时，明确的首次拒绝由 Pi 自带的重试预算处理，不叠加网关重发。会话绑定与[上游提示词缓存](docs/account-automation.md#上游提示词缓存结论实测)是两件事，不能保证跨账号保留缓存或加密推理。

后台在 access token 到期前续期。如上游返回新的 refresh token，会原子更新凭证文件。上游不提供额度时，管理页不会拿本地请求计数冒充剩余额度。

## 配置与数据

启动命令和管理 CLI 必须使用同一套网关配置：

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `SIWC_DATA_DIR` | `~/.siwc-gateway` | 网关与代理的运行目录，建议放在 Git 仓库之外 |
| `SIWC_HOST` | `127.0.0.1` | 网关监听地址；指定 IPv4 或 `localhost`，不支持通配监听 |
| `SIWC_PORT` | `8318` | 网关端口 |
| `SIWC_WEBSOCKET` | `0` | 仅 `1` 启用可选模块 `siwc_ws.py`；启用前先安装锁定依赖 |
| `SIWC_CODEX_CATALOG_VERSION` | `0.177.4` | 仅用于模型目录的 `client_version`，须为数字三段版本；不改变推理 User-Agent |
| `SIWC_MAX_REQUEST_MIB` | `128` | 推理请求整包上限（MiB，非负整数）；`0` 关闭本地推理体积限制，重启网关生效 |
| `SIWC_PROXY_HOST` | `127.0.0.1` | 代理监听地址；指定 IPv4 或 `localhost`，不支持通配监听 |
| `SIWC_PROXY_PORT` | `8319` | 代理端口 |
| `SIWC_PROXY_KEY` | 未设置 | 代理专用密钥；监听非回环地址时必填 |
| `SIWC_QUOTA_INTERVAL` | `600` | Codex 额度自动探测间隔（秒） |
| `SIWC_RELOGIN_FILES` | 见专题档 | 自动重登凭证文件列表（冒号分隔）；`SIWC_RELOGIN_WORKDIR`/`SIWC_RELOGIN_IMAGE` 同见专题档 |

`credentials.json` 包含网关密钥、OAuth token 和运行状态；在 Linux 上应仅允许服务用户读取（`0600`）。`gateway.log`、`proxy.log` 和凭证备份也不应提交。旧部署的数据不会自动导入；如需迁移，应先备份，确保同一状态目录只有一个网关进程写入。

### 图片与请求体积

`/v1/responses` 和 `/v1/chat/completions` 按 HTTP `Content-Length` 计整包（含 Base64 图片、历史文本、推理项、工具等），不按图片张数或 token 数裁剪。其他 POST 保持 20 MiB 上限。网关在内存中解析并重新编码 JSON，并发大请求的内存开销可能远超包体，不建议默认设为 `0`。

- 本地超限返回 `413`（`gateway body too large`，含字节数和上限），不会转发。上游 HTTP `413` 返回 `upstream_error`，不会换账号重发或触发冷却。遇到上游超限需缩小图片或压缩历史。
- [公开视觉 API](https://developers.openai.com/api/docs/guides/images-vision)的请求限制不保证适用于 Codex 通道。默认仍是普通 HTTP JSON，不是 [zstd 压缩请求](https://developers.openai.com/api/docs/guides/production-best-practices)。WebSocket 仅在网关和 Pi 两端显式开启后使用。

### 可选代理

```sh
python3 siwc_proxy.py
# 另开终端检查是否启动
curl -fsS http://127.0.0.1:8319/
```

代理支持 CONNECT 和普通 HTTP 转发。HTTPS 的 TLS 由客户端和目标服务建立，代理不解密。代理能访问宿主机可达的目标；仅在本机或可信私网中使用，私网监听还应通过 ACL 限制客户端。可用 `--host`、`--port` 覆盖代理地址；同时设置网关进程的 `SIWC_PROXY_HOST` / `SIWC_PROXY_PORT` 才能让管理页显示正确。优先通过环境变量提供代理密钥，不要写入命令行或服务文件。

### Linux 常驻运行（可选）

[systemd 用户服务模板](deploy/systemd/) 假定代码位于 `~/siwc-gateway`、Python 位于 `/usr/bin/python3`。其他位置请先编辑复制后的模板。以下是在**新部署**中安装网关服务的示例，从仓库根目录执行：

```sh
install -Dm644 deploy/systemd/siwc-gateway.service "$HOME/.config/systemd/user/siwc-gateway.service"
systemctl --user daemon-reload
systemctl --user enable --now siwc-gateway.service
journalctl --user -u siwc-gateway.service -f
```

如果需要常驻代理，可同样安装并启用 `siwc-proxy.service`。两项模板均可从 `~/.config/siwc/siwc.env` 读取上表的配置（`KEY=value` 格式，文件权限 `0600`）。如果需要退出登录后仍运行，由服务器管理员配置 user lingering。

## 测试

```sh
python3 -B -m unittest -v
```

测试使用模拟上游和临时数据，不读取生产凭证，不请求上游服务。
