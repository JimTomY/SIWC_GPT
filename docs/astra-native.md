# Astra：Pi 扩展、网关与验证

此扩展只处理 `gxy-gpt/gpt-6.3-astra` 的 `openai-responses` 请求。默认不改模型、思考档位、工具或目标上游，不在启动时联网。无需替换 Pi、修改全局 `node_modules` 或把密钥写入扩展。目录声明、协议能透传、推理实际生效是三种不同的证据。

> 2026-12-14 抽检：建议日常使用 `/goal` 或 `/persistent agent`。两条订阅通道对公开 Persistent beta 均返回 400；Fast 请求均回报 `default`。音频优先用 `/astra-route codex`，SIWC 的样本未通过。具体证据和局限见 [审计报告](astra-audit.md)。

## 安装和回滚

将仓库中的整个 `pi/siwc-astra/` 复制到 `~/.pi/agent/extensions/siwc-astra/`，包括 `index.ts`、`protocol.mjs`、`media.mjs`、`transport.mjs`。不要把测试目录复制进去。若已有旧版，先移出自动发现目录备份。用 `/reload` 或重启再执行 `/capabilities local`。已有全局安装时不要再用 `-e` 重复加载。

`/astra-reset` 恢复本人的扩展默认值。会话内的修改与原生回放状态只在当前进程内保存，切模型、切分支、换会话或重载都会复位。卸载时把扩展目录整个移出 `extensions/` 后 `/reload`。网关是独立部署的；撤回时恢复上一版脚本和环境变量并重启服务。代码不会自动发布，不需要迁移账号库。

## 个人默认值

要让 Astra 默认尝试 WS 并请求 Fast，在 Pi 的用户目录创建 `~/.pi/agent/siwc-astra.json`（指定 `--agent-dir` 时放在该目录），然后 `/reload`：

```json
{ "ws": true, "fast": true }
```

两项独立生效，只有布尔值 `true` 才开启。未配置时仍用 HTTP/SSE、不请求 Fast。只读用户目录，不读取项目设置。`/capabilities local` 显示 `WS? · Fast?` 表示已预置；首次用户请求前才检查 WS 能力，网关不支持时保留 SSE。Fast 可能额外消耗额度，实际档位以上游返回为准。临时关闭用 `/astra-ws off`、`/fast off`；要改默认值，编辑该文件并 `/reload`。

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

## 原生请求开关

建议先用新会话，一次只启用一项。除 `/persistent`、媒体外，选择在当前会话中持续，直到复位。实验性选项可能导致上游报错、消耗更多额度或把更多内容发给上游；不支持时先 `/astra-reset`。扩展不在请求出错后自动改成另一种协议重发。

| 命令 | 行为 |
|---|---|
| `/astra-ws on`、`/astra-ws status`、`/astra-ws off` | [WebSocket 增量传输](websocket.md)。须新版网关启用；可在个人默认值中预置。 |
| `/capabilities local` | 只看本地状态及命令。 |
| `/capabilities` | 读取当前已配置网关的缓存快照。不使用推理请求，不记录 API Key，不跟随重定向。 |
| `/astra-route codex`、`/astra-route siwc`、`/astra-route auto` | 两种显式路由先确认网关支持 `route_selection`，否则保持原设置。`auto` 回到原路由。更换路由会清空回放和持续模式预置，建议开启新会话。 |
| `/persistent native` | 须先显式选通道。下一任务试用 **公开 Responses beta**：不发固定 effort，发送 `reasoning.experimental.persistent.deadline="24h"`、`clock`、`store:false` 和加密推理回传。24h 是服务端窗口，不是本地计时器或工作保证。未模拟私有客户端的 `disabled` 档。 |
| `/fast on`、`/fast off` | 两条订阅通道均按各自目录请求 `service_tier=priority`。`Fast→default` 表示上次实际回报默认档；`Fast?` 表示已开启请求但尚未确认返回档位，不代表服务端提速。 |
| `/verbosity low\|medium\|high\|auto` | 设置 `text.verbosity`，`auto` 不注入。 |
| `/vision original\|high\|low\|auto` | 修改发给上游的 `input_image.detail`，不能恢复已被 Pi 缩小的图。 |
| `/astra-schema strict\|developer\|both\|off` | 仅对原本没有 strict 设置、字段全部必填且封闭的简单函数 schema 标记 strict；不擅自修改字段。developer 将 system 消息改为 developer。 |
| `/astra-compact 200000`、`/astra-compact off` | 发送 `context_management` 压缩阈值，按返回顺序回放 compaction 项，不擅自裁剪 Pi 的历史。Pi 本身的上下文估计和 `/compact` 仍有效。这不同于手动调用网关的 `/v1/responses/compact`。 |
| `/native-tools web image code files:vs_…` | 可选一个或多个，替换当前托管工具集：Web 搜索、PNG 图片生成、代码解释器、已有向量库检索。`/native-tools off` 清除。这是上游执行，不是本地工具审批。 |
| `/astra-save-image 输出.png` | 仅在明确调用时把最近捕获的 PNG 写入新文件；绝不覆盖。关闭托管工具或复位前保存。 |

`∞ API?` 表示未确认。观察到 `response.output` 中带有效截止值的 `reasoning_deadline` 后才显示 `∞ API`。多轮任务中找不到相同的消息/工具锚点、没有观察到截止时间却要求继续调用工具等情况会中止原生续跑并提示。回放只保存按白名单筛选的补充项（总计不超过 16 MiB、256 批），依附于原有消息 ID 和内容摘要；普通文本、工具执行与推理项仍由 Pi 负责。不同会话不复用原生状态。Pi 自身压缩后原生计时状态会被清除。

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

可选 `baseline`、`fast`、`persistent`、`verbosity`、`strict`、`audio`、`image`。工具要求握手确认通道隔离和单次尝试：不在账号间重放、不跟随跳转，使用合成输入，限定 64 个输出 token 和连接读取超时。即使客户端超时，上游仍可能已处理请求。`advertised` 仅目录；`accepted` 仅观察到成功完成；`verified` 只指观察到指定证据（如截止时间项、示例回复或 schema 符合），不证明持续运行时长、计费或速度；`unknown` 不能作为不支持的结论。
