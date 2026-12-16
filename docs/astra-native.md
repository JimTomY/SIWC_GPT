# Astra：Pi 扩展、网关与验证

此扩展只处理 `gxy-gpt/gpt-6.3-astra` 的 `openai-responses` 请求。默认不改模型、思考档位、工具或目标上游，不在启动时联网。无需替换 Pi、修改全局 `node_modules` 或把密钥写入扩展。目录声明、协议能透传、推理实际生效是三种不同的证据。

> 2026-12-15 真实 Pi SDK + 生产网关：两条订阅通道均拒绝公开托管 Persistent（SSE 明确拒绝 clock；WS 拒绝，原因未透传）。两条 WS 通道都已验证客户端计时 + 原生内联压缩 + 工具续轮。见 [复测和复现步骤](astra-audit.md#pi-live)。

## 安装和回滚

将仓库中的整个 `pi/siwc-astra/` 复制到 `~/.pi/agent/extensions/siwc-astra/`，包括 `index.ts`、`protocol.mjs`、`media.mjs`、`transport.mjs`、`native.mjs`。不要把测试目录复制进去。若已有旧版，先移出自动发现目录备份。用 `/reload` 或重启再执行 `/capabilities local`。已有全局安装时不要再用 `-e` 重复加载。

`/astra-reset` 恢复本人的扩展默认值。除明确保存的 Fast 偏好外，会话内的修改与原生回放状态只在当前进程内保存，切模型、切分支、换会话或重载都会复位。卸载时把扩展目录整个移出 `extensions/` 后 `/reload`。网关是独立部署的；撤回时恢复上一版脚本和环境变量并重启服务。代码不会自动发布，不需要迁移账号库。

## 个人默认值

Astra 默认使用 `/vision original`；可用 `/vision auto` 暂时恢复提供商默认值。为避免 Pi 在入库前缩图，请在用户 `~/.pi/agent/settings.json` 中**合并** `"images": {"autoResize": false}`，随后 `/reload`。这项 Pi 设置对所有模型生效，不会恢复已缩小的历史图片。大图可能提高费用或触发 413。

要让 Astra 默认尝试 WS、关闭 Fast，并按配置窗口的 90% 请求原生压缩，在 Pi 的用户目录创建或合并 `~/.pi/agent/siwc-astra.json`（指定 `--agent-dir` 时放在该目录），然后 `/reload`：

```json
{ "ws": true, "fast": false, "compact": "codex" }
```

若不允许推理回退到 HTTP，将上例的 `"ws": true` 改为 `"ws": "only"` 并 `/reload`，或在当前会话执行 `/astra-ws only`。用 `/astra-ws status` 确认显示 **WS Only**。旧版扩展不认识该字符串，务必先更新扩展；完整的断线续收还需要升级网关。见 [WS Only 如何恢复](websocket.md#ws-only-如何恢复)。

三项独立生效。`ws` 为布尔值 `true` 时优先 WS、允许安全回退，`"only"` 时禁止回退；`fast` 只接受布尔值 `true` 开启；`compact` 可设为 `"codex"`（窗口 90%）或 `"auto"`（省略阈值），其他值或省略均关闭。未配置时仍用 HTTP/SSE、不请求 Fast 或原生压缩。只读写用户目录的偏好文件，不读取项目设置。`/capabilities local` 显示 `WS? · Fast?` 表示已预置；首次用户请求前才检查 WS 能力，网关不支持时 `only` 停止请求，`on` 保留 SSE。Fast 可能额外消耗额度，实际档位以上游返回为准。`/astra-ws off` 仍只临时关闭 WS。

`/fast off` 和 `/fast on` 立即生效并仅保存 `fast` 字段。`/fast status` 查看当前值和默认值。文件格式错误或不可写时只切换当前会话并提示未保存。保存成功后，切换分支、`/astra-reset`、重载、新会话和重启都沿用已保存的值。其他已运行的 Pi 进程需 `/reload`。

使用 `pi-yyp-config` 3.1.1 时，在主力机用 `pi-sync publish` 发布，其他已初始化的电脑执行 `pi update --extensions`，核对快照编号后重启或 `/reload`。同步按白名单传递 `ws`、`fast`、`compact`，不是整份文件。关闭 Astra 同步或设置单机覆盖的电脑例外。命令不会自动推送；消费机本地更改可能在下次同步时被覆盖。同步 `"only"` 请用 3.1.2 或更新版本，消费机更新后先重启或 `/reload`，再核对实际状态。

## 不依赖新网关的本地功能

```text
/goal 只检查当前仓库的测试失败，找出原因，运行最小回归并报告，不做部署。
/persistent agent 2
/persistent status
/persistent off
/persistent stop
/ultra on
/ultra off
```

- `/goal 文本` 直接启动目标。`/persistent agent [1-5]`（或 `on`）只预置**下一个**任务；默认最多 3 次额外续跑。没有预置时 `/goal` 使用本地模式。一次性的 Goal/Ultra 行为提示追加到当前任务尾部，不再重写最早的系统提示，以减少缓存前缀变化。模型判断仍有可执行的下一步时，末行用 `[[ASTRA:CONTINUE]]` 请求续跑。完成、阻塞、无进展、重复步骤、中止、出错或已有排队输入时不会追加。经过 20 分钟或累计输出达到 80,000 token 后不再注入续跑。这些边界只控制扩展追加的请求，不取消普通工具循环，不是整次运行的计费硬上限。
- `off` 关闭预置或不再续跑，`stop` 同时尝试中止当前持续任务；普通任务用 Esc。没有系统后台服务、定时唤醒或重启自动恢复。
- `/ultra on` 要求已有活动的 `subagent` 工具。它向模型提供本地委派策略（最多两个非递归工作者的指导，非运行时硬限制），由主模型按任务决定是否使用。不是 Codex 私有 Ultra 编排，不发送 `effort: ultra`，也不改变 Pi 权限。子代理有独立用量。

## 推荐：订阅通道上的计时与原生压缩

在新会话里逐行输入。也可指定 siwc。压缩是会话级开关，计时只针对下一项任务，二者可以单独使用。

```text
/astra-route codex
/astra-compact codex
/persistent client 60
只读检查该项目测试失败的原因，给出可复现的证据与建议，完成即停。
```

- `/astra-compact now` 空闲时立即请求一次原生内联压缩，消耗模型额度。只对本轮使用低阈值（通常 2048 tokens），不改变常规模式。如果已设置更低的固定阈值，则沿用较低值。无需再发送问题。先关闭托管工具（`/native-tools off`），保持 `retry.provider.maxRetries` 为默认的 0。它不会消耗预置的 `/persistent` 任务。
- 这次请求会在 Pi 历史中追加一条隐藏的维护消息和模型的简短回复，禁用工具，最多输出 256 tokens。**回复 `OK` 不等于压缩成功**；只有扩展提示「已确认本次原生加密压缩」才表示收到了可回放的结果。上游未触发、请求中断或结果无效时不会改用文本摘要。自动压缩关闭时也可执行 `now`；之后只回放已确认的结果，不会持续请求压缩。再次执行 `/astra-compact off` 可清空回放。
- `/astra-compact codex` 取 Pi 当前模型的配置窗口 `contextWindow` 的 90%，向下取整。872,000 对应 784,800 tokens；272,000 对应 244,800。它只设压缩阈值，不选路由，不改变 Pi 窗口或本地摘要设置。
- `/astra-compact auto` 仅发送 `context_management: [{"type":"compaction"}]`，不传 `compact_threshold`。上游是否触发、何时触发取决于通道，不保证按任务动态调整，也不自动回退到固定值。此前真实测试使用显式阈值 2048，不能证明省略阈值时的行为。
- `/astra-compact 200000` 显式指定固定阈值，须为至少 1024 且低于配置窗口的整数。极低阈值只用于测试，可能导致每轮压缩并增加开销。
- `/astra-compact status` 显示模式、已确认的加密压缩次数、最近一次确认压缩的请求输入量（上游 `usage.input_tokens`，不是触发阈值或节省量）和最近请求省去的历史项数。更换模式或阈值会清空内存回放和计数。`/astra-compact off` 临时关闭，下次请求使用 Pi 的完整当前历史；重置或重载时恢复个人默认值。
- 使用 [Responses 原生内联压缩](https://developers.openai.com/api/docs/guides/compaction)，不是单独的 /responses/compact 端点。只有完整响应中的加密 compaction 项才能触发。Pi 对原始输入前缀与助手锚点做校验，之后仅精简发给上游的请求，保留指令、最新压缩项、配置更新和完整后缀。若切断工具调用与结果配对，或属于媒体、托管工具、托管原生计时请求，则不做前缀裁剪。不删除或替换 Pi 的原始消息。手动压缩当轮的用量仍反映压缩前的输入，下一次普通请求才使用新窗口。
- 系统摘要、切换分支、路由或模型、重载及单次计时任务结束会清除相应的回放。原生压缩不能替代 Pi 的本地压缩或持久备份；跨身份不能保证密文仍可用。保留大量原始用户消息时，上传体积下降不代表计费 token 也下降。

## 客户端计时实验

安装新版扩展并 `/reload` 后，在新会话里试一个有明确验收条件的小任务：

```text
/persistent client 10
只读检查该项目的失败测试，给出最小复现和修复建议，完成即停。
```

- `/persistent client [分钟]` 只预置下一次用户任务，也可以接 `/goal 目标`。默认 30 分钟，可填 1–1440；从任务开始计时，不要求切换路由。状态栏显示 **Pi 时限**，不会显示 `∞ API`。仅此任务用 `reasoning.effort="disabled"` 代替固定推理档，扩展暂不请求 Fast。`disabled` 是 Codex 在此模式采用的传输值，不是更高的推理档；没有证据表明效果优于 Max。
- Pi 临时提供只读函数 `curr_time`；如与已有工具冲突或被 Pi 的工具白名单排除，不要开启。预算说明只为该任务注入，工具续轮与重试不会刷新截止时间。启停会改变请求选项和工具列表，可能导致一次全量上传或影响缓存。不要在重要长会话中来回试验。
- 该模式使用 Pi 普通工具循环，不发送托管 `clock`，不注入额外续跑轮次，不让模型等满时限。模型可提前结束，Pi 进程须保持运行。时限到后扩展尝试中止当前运行，不是后台作业、硬计费上限或外部操作回滚。`/persistent off` 移除计时但不取消正在执行的工作；要中止用 `/persistent stop` 或 Esc。任务结束、排队的下一条用户消息、切模型/分支或重载都会清除计时状态。

## 原生请求开关

建议先用新会话，一次只启用一项。除 `/persistent`、媒体外，选择在当前会话中持续，直到复位。实验性选项可能导致上游报错、消耗更多额度或把更多内容发给上游；不支持时先 `/astra-reset`。扩展不在请求出错后自动改成另一种协议重发。

| 命令 | 行为 |
|---|---|
| `/astra-ws on`、`/astra-ws status`、`/astra-ws off` | [WebSocket 增量传输](websocket.md)。须新版网关启用；可在个人默认值中预置。 |
| `/capabilities local` | 只看本地状态及命令。 |
| `/capabilities` | 读取当前已配置网关的缓存快照。不使用推理请求，不记录 API Key，不跟随重定向。 |
| `/astra-route codex`、`/astra-route siwc`、`/astra-route auto` | 两种显式路由先确认网关支持 `route_selection`，否则保持原设置。`auto` 回到原路由。更换路由会清空回放和持续模式预置，建议开启新会话。 |
| `/persistent native [0-3]` | 须先显式选通道。公开 Responses beta：不设固定 effort，发送托管 clock、24h deadline、store:false 和加密推理回传。数字为额外续期上限，默认 0。只在有合适的工具结果时申请，确认 updated 和更晚的截止时间后才计数。不是运行保证。 |
| `/persistent hybrid [0-3]` | 同样要求服务端支持，最多另加三轮由模型请求的 Pi 复核；不是原生失败后自动降级。 |
| `/persistent pause`、`/persistent resume [0-3]` | 原生任务断点只保存当前分支的进度书签，不存上游状态。重新打开原会话，选择原通道后手动恢复，重新申请窗口。媒体及托管工具除外。 |
| `/fast on`、`/fast off`、`/fast status` | 开关保存为个人默认值，status 仅查看。启用时两条订阅通道均按各自目录请求 `service_tier=priority`。`Fast→default` 表示上次实际回报默认档；`Fast?` 表示已开启请求但尚未确认返回档位，不代表服务端提速。 |
| `/verbosity low\|medium\|high\|auto` | 设置 `text.verbosity`，`auto` 不注入。 |
| `/vision original\|high\|low\|auto` | 默认 `original`，修改用户附件及函数结果的 `input_image.detail`，不能恢复已被 Pi 缩小的图。 |
| `/astra-schema strict\|developer\|both\|off` | 仅对原本没有 strict 设置、字段全部必填且封闭的简单函数 schema 标记 strict；不擅自修改字段。developer 将 system 消息改为 developer。 |
| `/astra-compact now`、`/astra-compact codex`、`/astra-compact auto`、`/astra-compact 200000`、`/astra-compact status`、`/astra-compact off` | 设置或查看内联原生压缩，细节见上文。Pi 的 `/compact` 仍是独立摘要。 |
| `/native-tools web image code files:vs_…` | 可选一个或多个，替换当前托管工具集：Web 搜索、PNG 图片生成、代码解释器、已有向量库检索。`/native-tools off` 清除。这是上游执行，不是本地工具审批。 |
| `/astra-save-image 输出.png` | 仅在明确调用时把最近捕获的 PNG 写入新文件；绝不覆盖。关闭托管工具或复位前保存。 |

`原生 API?` 表示未确认。只有观察到 `response.output` 中带有效截止值的 `reasoning_deadline` 才显示确认后的时限。多轮任务中找不到相同的消息/工具锚点、没有观察到截止时间却要求继续调用工具等情况会中止原生续跑并提示。回放只保存按白名单筛选的补充项（总计不超过 16 MiB、256 批），依附于原有消息 ID 和内容摘要；普通文本、工具执行与推理项仍由 Pi 负责。不同会话不复用原生状态。Pi 自身压缩后清除旧计时状态，普通原生任务保留本地总预算，并在下一轮重新确认服务端窗口。只有收到明确的请求前限额及可用的重置时间才能安排长等待；网关未必透传。

### 一次性媒体

```text
/astra-media image "D:\Screenshots\high resolution.png" -- 看清右下角的小字并解释。
/astra-media audio recording.wav -- 说话人之间发生了什么？
/astra-media video file-EXAMPLE -- 找出画面中第一次出现错误的时间。
```

需交互确认。音频 WAV、MP3、M4A、OGG；图片 PNG、JPEG、WebP。检查文件签名，单个本地文件上限 20 MiB；不是完整的格式或时长校验。原图直接构造 `input_image`，不走 Pi 附件缩放。视频只引用上游已有的文件 ID，需要同一上游账号有权限；不包含本地视频上传、切片或 Files API。媒体字节仅在本次任务内注入请求，包括工具续轮，后续用户消息不继承。扩展不把原始媒体写进会话；上游、其他调试扩展、模型回答及其工具调用可能含相关内容，请勿发送不应外传的文件。

## 上线后验证

1. 在获得部署授权后按既有流程备份并更新网关脚本、重启、检查 `/health`。`SIWC_CODEX_CATALOG_VERSION` 只影响目录查询；不要用改推理头代替协议适配。
2. 由已认证的客户端请求一次 `/v1/models`，让过期目录按正常 TTL 刷新。`/v1/capabilities` 只看当前缓存；`listed:false` 或 `siwc_fallback` 不等于实测不支持。老缓存可能暂时缺少新字段。
3. 在能通过 `127.0.0.1` 访问网关的环境运行下列只读命令。工具默认从 `SIWC_DATA_DIR` 的状态获取网关密钥，或者使用已安全注入的 `SIWC_GATEWAY_KEY`。非回环部署可通过受信任的本地 SSH 转发和 `--port` 访问。不要把密钥放到命令行或提交到 Git。

```sh
python3 -B tools/siwc_native_probe.py
```

**以下每行各发一个真实推理请求，可能消耗额度，非默认验证步骤。** 先验证 baseline，再逐个验证具体功能；每条通道的证据单独记录：

```sh
python3 -B tools/siwc_native_probe.py --live --route codex --feature baseline
python3 -B tools/siwc_native_probe.py --live --route siwc --feature persistent
```

可选 `baseline`、`fast`、`persistent`、`clock`、`client-clock`、`verbosity`、`strict`、`audio`、`image`。`clock` 只测托管时钟；`persistent` 另加公开 deadline 参数；`client-clock` 只观察 `disabled` 回报和本地函数调用请求，不执行函数或提交第二轮，始终不凭此认定托管持续推理已验证。工具要求握手确认通道隔离和单次尝试：不在账号间重放、不跟随跳转，使用合成输入，限定 64 个输出 token 和连接读取超时。即使客户端超时，上游仍可能已处理请求。`advertised` 仅目录；`accepted` 仅观察到成功完成；`verified` 只指观察到指定证据（如截止时间项、示例回复或 schema 符合），不证明持续运行时长、计费或速度；`unknown` 不能作为不支持的结论。
