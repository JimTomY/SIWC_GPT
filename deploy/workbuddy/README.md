# WorkBuddy 会话缓存透传补丁

本目录归档 workbuddy 客户端接入本网关时，服务器侧为提升 prompt cache 命中率所做的本地修改。
这些文件部署在网关主机上，不属于 siwc_gateway.py 本体，故单独存放以便版本管理。

## 背景

WorkBuddy 通过 OpenAI 兼容的 `/v1/chat/completions` 调用本网关。其请求带 `X-Conversation-ID`
头用于标识会话，但不带 `prompt_cache_key`，导致网关无法把同一会话的连续请求识别为续轮，
上游缓存命中率接近 0。

## 修改内容

`admin_server.py`（33213 反向代理）在转发 chat 请求前执行 `bind_conversation()`：

- 读取 `X-Conversation-ID` 头，校验为单个合法标识；
- 若请求头已带 `session-id` / `session_id` / `x-session-id`，或 body 已带 `prompt_cache_key`，则原样透传、不改动；
- 否则仅对 `model == "gpt-6.3-astra"` 的请求，注入由该标识确定性派生的 `prompt_cache_key`

  (`uuid5(NAMESPACE_URL, "siwc:wb:chat:v1:" + conversation_id)`)；

- 解析失败或非 JSON 请求原样透传。

网关侧 `siwc_gateway.py` 会把该 key 作为上游 `session_id` 头转发（见提交 e7b3084），
从而使同一 WorkBuddy 会话的连续请求命中上游 prompt cache。

## 效果

真实会话实测：修复前连续请求缓存命中 0%；修复后同会话续轮缓存命中率约 99.7%。

## 部署

```sh
install -m 644 deploy/workbuddy/admin_server.py /opt/gw-panel/admin_server.py
install -m 644 deploy/workbuddy/gw-admin.service /etc/systemd/system/gw-admin.service
systemctl daemon-reload && systemctl restart gw-admin
```

`gw-admin.service` 监听 33213，反向代理到本机 8318 的网关服务。

## 兼容与回退

- 不使用 WorkBuddy 的请求不受影响；Pi 的 WebSocket 增量链路完全独立，不受本补丁影响。
- 回退：恢复未打补丁的 admin_server.py 并重启 gw-admin 即可。
