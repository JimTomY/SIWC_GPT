# GPT-6.3 Astra 升级审计（2026-12-14）

**更新：网关已部署，通过健康检查、鉴权和两条通道的基础推理检查。原生持续推理未通过；Fast 未确认提速。** 下方保留首轮离线审计，并补充线上样本。结果只描述本次测试的账号、通道和请求形状，不是订阅权益或长稳认证。

> 后续有独立的 [WebSocket 实现和 SIWC 缓存对照记录](websocket.md)。下方范围、文件数、测试数和已知缺口描述首次上线版本。

<a id="pi-live"></a>

## 2026-12-15：真实 Pi SDK → 已部署网关 → 订阅上游

此次仅检查服务端持续推理与压缩，未部署或重启服务。Pi 1.10.0，Node 24.11.1，合成任务，使用临时工作目录、内存会话，禁用常规工具、Fast、Pi 自动重试和本地自动压缩。网关正常的路由和错误处理仍有效，不保证测试与后续用户请求使用同一个后端。未验证长跑、服务端续期、跨身份连续性或其他 API 入口。

| 项目 | Codex | SIWC |
| --- | --- | --- |
| 网关缓存目录 | persistent、clock、86400s | 同左 |
| HTTP 普通/仅 clock/clock + 24h，单次探测 | 200 / 400 / 400 | 同左 |
| 真实 Pi 托管原生，HTTP SSE | 400，unsupported tool type: clock | 同左 |
| WS 同一连接普通请求 → 托管原生请求 | 普通完成 → siwc_ws_rejected | 同左 |
| 真实 Pi 托管原生，WS | 拒绝，无 reasoning_deadline | 同左 |
| 真实 Pi 客户端计时，WS | 两轮完成，curr_time 一次，UTC 标记正确 | 同左 |
| 独立 `/responses/compact` 端点 | 404 | 502（该次探测后首次单次请求还遇到 503，稍后恢复） |
| 实际使用的 `/responses` 内联压缩 | SSE 和 WS 均有加密项，移除前文后随机码正确 | 同左 |

另在网关主机的独立只读进程中，对 SIWC 通道使用同一内存快照和单次尝试逻辑，对照普通 `/responses` 与 `/responses?beta=true` 的托管请求。两次均为 HTTP 400；仅补 query 不解决该入口问题。未更改线上请求路由或服务。

WS 适配器的 HTTP 200 只是将 WS 帧适配成 SSE 的外层状态，错误帧不代表生成成功。WS 拒绝原因未透传，不能把 HTTP 的字段级错误直接当作 WS 证据。工具和价格表声明都不是服务端授权。只有托管 `reasoning_deadline` 与一次成功的本地工具往返才能通过 native 验证。未尝试通过换账号或伪造计时项来获取能力。

**内联压缩验证**：在旧助手消息里放随机项目码和合成填充，阈值 2048。首轮收到具有非空 encrypted_content 的 compaction 项，下一轮上送内容无项目码明文，回答精确命中。以下是每次独立测试的首轮 → 续轮数值，不是平均值，也不是同一上下文的计费 A/B。

| 合成场景 | `input` 数组 JSON 字节 | 上游报告的输入 tokens |
| --- | ---: | ---: |
| Codex SSE | 19,166 → 4,958 | 2,507 → 202 |
| SIWC WS | 19,166 → 4,662 | 2,484 → 180 |
| Codex WS，客户端计时 + 压缩 + 工具回传 | 19,594 → 7,179 | 2,718 → 455 |
| SIWC WS，客户端计时 + 压缩 + 工具回传 | 19,594 → 7,519 | 2,744 → 480 |

组合测试同时验证随机项目码与本轮工具返回的准确 UTC 时间。两轮均回报 `effort=disabled`，均无托管 deadline。另测把填充放在**用户**消息时，Codex WS 和 SIWC SSE 的续轮都准确恢复标记，数组字节也减少，但报告的输入 token 分别从 2,472 到 2,541、2,464 到 2,537，并再次发生压缩。不要假定上传变小一定节约 token，避免极低阈值。

### 显式复测

在仓库根目录用 Git Bash，`PI_SDK_PATH` 指向已安装 Pi 包。使用该 Pi 配置的 `gxy-gpt`，加载本仓库扩展而非用户所有扩展。每次只选一条通道、一种传输、一项检查，真实消耗额度；`native` 在当前入口预计非零退出。不要对生产环境自动循环。输出只含状态分类、布尔值和计量。独立端点不作为自动回退。

```bash
export PI_SDK_PATH="$(npm root -g)/@earendil-works/pi-coding-agent"
node tools/siwc_pi_verify.mjs --live codex sse native
# 可选参数：siwc|codex、ws|sse、native|client|compact|combined
```

参考：[Persistent reasoning](https://developers.openai.com/api/docs/guides/persistent-reasoning) · [内联压缩](https://developers.openai.com/api/docs/guides/compaction) · [Codex 对 persistent 的 effort 映射](https://github.com/openai/codex/blob/main/codex-rs/protocol/src/openai_models/reasoning_effort.rs)。

## Persistent 复测

**结论：订阅 HTTP 入口拒绝公开协议必需的托管 `clock`；Codex 风格的客户端计时和普通函数续轮可用，两者不是同一种能力。** 2026-12-14，分别固定一个授权 Codex 和一个 SIWC 身份，从网关所在机器直接检查上游 Responses SSE 的脱敏结果，排除网关错误归一化干扰。每通道 6 次合成请求，每次最多 256 个输出 token，不换号、不续期、不执行外部操作。使用 `store:false`，从首轮包含 `reasoning.encrypted_content`；未请求 Fast 或后台模式。

| 请求 | Codex | SIWC |
|---|---|---|
| 基线 | 200，OK | 200，OK |
| 公开 `clock` + `reasoning.experimental.persistent.deadline="24h"` | 400 | 400 |
| 仅托管 `clock` | 400，工具类型不支持 | 400，同左 |
| 仅公开 deadline | 400，`tools` 需包含 `clock` | 400，同左 |
| `effort:"disabled"` + 90 秒客户端预算提示 + 普通 `curr_time` 函数 | 200，调用函数 | 200，调用函数 |
| 同一身份原序回放并提交函数结果 | 200，正确返回工具内随机标记 | 200，同左 |

成功响应共报告 640 输入、54 输出 token。最后两轮两侧都回报 `reasoning.effort="disabled"`，**未返回** `reasoning_deadline`，这些短题的 reasoning tokens 均为 0。它们只证明了协议接受与工具往返，不能证明实际长期推理、任务质量、后台执行或 24h 的服务端授权。未做任何真实长跑或线上 WS 同项测试；不能外推到其他账号、官方 API Key 或不同入口。

[公开 Responses 文档](https://developers.openai.com/api/docs/guides/persistent-reasoning)要求托管时钟、`24h`、不设固定 effort；`background` 是可选的。另查 Codex 0.177.4 源码：[effort 映射](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/protocol/src/openai_models/reasoning_effort.rs)、[客户端预算和时间提醒](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/src/session/time_reminder.rs)、[多轮请求快照](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/tests/suite/snapshots/all__suite__scenarios__persistent_deadline_refreshes_only_on_new_turns.snap)。Pi 的 [`/persistent client`](astra-native.md#客户端计时实验) 仅借鉴其客户端机制，使用普通函数、固定时限，不照搬其工具命名空间、动态续期和调度。Pi CLI 的 HTTP/WS 回环测试验证了工具执行、WS 增量回传和普通任务恢复；不能当作线上端到端证据。

## 发布后抽检（2026-12-14）

核心脚本已备份并原子替换，账号清单及网关密钥一致。匿名能力查询返回 401，认证查询与健康检查返回 200。模型目录正常刷新出 13 项，两条通道都独立列出了 Astra，目录刷新耗时约 25 秒。建议优先改为后台刷新并保留上一版有效目录，不要在请求路径上等所有账号。

使用合成数据并指定通道，分 15 次小请求验证，每次最多 64 个输出 token，禁用单次探测的换号重放。11 次完成、4 次 HTTP 400。成功响应合计报告 187 输入和 69 输出 token；不据此推算费用。未进行长时间推理、性能基准或真实用户文件测试。

| 项目 | Codex | SIWC |
|---|---|---|
| 基线、严格 JSON 输出样例 | 回复和样例匹配 | 回复和样例匹配 |
| 原图 detail、verbosity | HTTP 200 | HTTP 200 |
| 内联 WAV 音频 | HTTP 200 | HTTP 400 |
| 公开 Persistent beta（clock + deadline） | HTTP 400 | HTTP 400 |
| Fast（priority） | HTTP 200，回报 default | HTTP 200，回报 default；另测 fast 值为 400 |

图片和音频只验证输入被接受，没有验证识别质量。400 不足以断定具体拒绝字段；本次没有测试私有协议。Pi 和探测工具已统一按订阅目录请求 priority，并报告上游实际返回的档位。修订后：本机与服务器隔离测试均 55 项 Python 通过，14 项扩展测试通过，TypeScript 0 个诊断，两种 Pi CLI 的模拟集成场景均通过。未开启全局额外计费功能。

## 首轮离线审计：范围与证据

- 网关：`siwc_gateway.py`，保留现有工作区的会话路由、请求大小约束和 SSE 实现，在其上增量修改。未改账号文件、私有部署配置、systemd、生产进程或 Pi 的全局模型配置。
- 对照依据：此前同一账号、同一请求头的只读模型目录查询中，`client_version=0.50.0` 返回 0 项，`0.177.4` 返回 13 项并列出 Astra。新版将目录版本独立配置，不改推理 User-Agent。**这个对照不证明任何推理能力可用。**
- 能力投影：仅发布受限布尔值、名称、数值及列表，包括实际字段 `support_verbosity`、`service_tiers`、`budget_seconds` 等。缓存和 API 均不透出 `model_messages`、内部指令或账号标识。按通道区分独立目录和借用目录；不把备用账号的能力当成当前账号授权。
- 传输：专用路由头、无状态 Responses、非流式 `/v1/responses/compact`、Chat 音频/图像精度/结构化输出/详细度/服务档位转换。探测工具默认只查缓存，真实探测必须明确选通道和项目。
- Pi：`pi/siwc-astra/` 的三个运行文件已复制到本机 Pi 全局扩展目录，源文件与安装副本逐字节一致。Pi 1.10.0 默认 Max 保持不变。命令与验证说明见 [astra-native.md](astra-native.md)。

## 复审发现与处置

| 风险 | 修复与回归依据 |
|---|---|
| 目录返回空或丢失服务档位、时间预算 | 目录与推理版本解耦；测试真实字段形状和旧缓存投影；不保存整段指令。 |
| 脚本只调用一次，网关却可能跨账号重试 | 增加显式单次尝试握手和请求头。HTTP 400/401/403/429/500、超时均在模拟环境验证只发一次；无可用的新鲜凭据时不发送。 |
| HTTP 跳转可能携带上游凭据、SSE 错误可能污染状态 | 凭据请求禁止自动跳转；回环 302 验证无第二次请求。单次探测的 SSE 失败不回传原始报错或引起账号冷却。 |
| 普通字段名含 billing/credit 导致误冷却与重放 | 缩小额度判定范围；压缩请求的参数错误不跨账号重发。 |
| 无效压缩窗口或截断 JSON 被误报成功 | 校验 `response.compaction`、非空输出和带密文的压缩项；非流式结构化 Chat 缺终止事件时报错。 |
| 误把响应回显当作原生持续推理证据 | 只识别 `output[]` 中有截止值的 `reasoning_deadline`，排除顶层回显。 |
| 普通任务继承目标、媒体或计时状态 | 绑定提交的提示；输入被拦截或被替代时取消待发状态；限制其存活时间。真实 Pi RPC 测试覆盖同一次运行内排队的用户输入。 |
| 丢失或编辑历史后错误接续原生任务 | 只回放已完成响应的白名单事件，按消息 ID 和语义摘要定位；遇冲突或工具续轮未确认时间窗口时中止原生任务。 |
| 自动续跑无界或与其他队列抢占 | 需要明确标记、有新步骤、无排队输入，检查错误、中止、次数、耗时及输出量。普通工具循环不受本策略代管。 |

## 首轮离线验证记录

| 检查 | 结果 |
|---|---|
| Python 3.14.0 / `python -B -m unittest -q` | 54 项通过（含原有 32 项；模拟和回环 HTTP） |
| Node 24.11.1 / `node --experimental-strip-types --test pi/test/astra.test.mjs` | 14 项通过 |
| TypeScript 5.9.3 / `strict, noEmit, allowJs, skipLibCheck` | 扩展入口对 Pi 1.10.0 类型检查 0 个诊断；不等同于对所有 JS 做严格静态检查 |
| `pi/test/rpc-smoke.mjs` | 分别使用开发 CLI 与实际 npm bundle，临时 agent 目录自动发现 14 条命令；每次运行 11 个模拟推理请求，均通过 |
| `git diff --check`、安装副本比对 | 通过；未暂存、提交或推送 |

RPC 验证复现：把 `PI_TEST_CLI` 设置为本机 Pi 安装目录下 `dist/bundle/cli.js` 的绝对路径，执行 `node pi/test/rpc-smoke.mjs`。可设置 `PI_TEST_EXTENSION` 指向安装副本的 `index.ts`。测试使用临时目录、假密钥、回环服务和本地只读工具，覆盖默认 Max、路由、Fast 请求、原生计时项在工具调用后的顺序、目标续跑、音频、排队消息隔离。不使用当前账号或真实模型。报告未将两次同样的冒烟场景重复计入单元测试总数。

## 边界与待验证项

1. 原生模式实现的是[公开 Responses beta](https://developers.openai.com/api/docs/guides/persistent-reasoning)，不是 Codex 私有配置。上游可能拒绝 `clock`、Fast、托管工具、媒体或压缩接口。请按指南先做一次小型基线验证，再逐项决定是否开启。`/ultra` 是复用 Pi 子代理的策略而非新的模型推理档。
2. `X-SIWC-Upstream` 只隔离通道类型；正常调用仍可能在同类账号间切换。文件、向量库、加密项不保证跨账号可用。自动压缩与托管工具的原生补充项只在内存里保留，不能在进程重启后恢复。
3. 本次未实现 WebSocket 增量传输、跨进程任务调度/休眠唤醒、后台响应查询取消、Files 上传、本地视频分段解码、原生 Computer Use/Tool Search 编排或会话内原生 effort 更新。视频支持已有服务端文件 ID。当前保持 HTTP SSE，未开放任何新监听端口。
4. 离线测试不是负载或长稳测试。建议发布前保留旧脚本，更新后先查健康状态、目录和只读能力接口。若基线有回归，停用扩展并还原旧脚本。上线及重启需单独批准。
