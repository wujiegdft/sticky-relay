# Sticky Relay

面向 Codex CLI 和 Claude Code 的轻量 Go 反向代理。两个客户端共用端口，各自独立切站。内置只读看板，分组显示当前线路、最近故障和 Token 缓存命中率。

## 为什么选择粘性故障转移

假设 A 返回 429，Codex CLI 重试时改走 B。即使 A 恢复，后续请求也留在 B，直到 B 出现触发切换的故障。同一池内的所有会话共享当前线路。这样能减少同一段上下文在不同站点间来回切换，增加复用提示词缓存的机会。如果中转站内部也会轮换账号，缓存命中仍无保证。

选型时，我们希望每站使用独立 Key，保留 Codex 的原始请求体，并能直接查看每站的失败记录和缓存命中率。

| 评估过的方案 | 取舍 |
| --- | --- |
| Nginx | 用 `error_page` 串联备用站很简单，但每个新请求仍从 A 开始。跨请求记住 B 需要额外维护状态。 |
| Caddy 2.11.9 | 配置简洁，但当时的稳定版需要额外处理上游返回 401、429 后的切站和跨请求记忆。 |
| Traefik 3.8.3 | 支持按状态码转到备用服务，但下一次请求仍可能回到主站。还要单独配置各站的认证中间件。 |
| HAProxy 3.3.17 | 最接近目标。用进程变量记住线路，配合 Codex CLI 重试，已通过本地模拟测试。每加一站都要维护后端和切换规则，统计 Token 还需要额外解析响应。 |
| CLIProxyAPI、relay-pool-gateway | 提供协议适配或请求规范化。评估时发现部分路径会改写请求字段，例如 CLIProxyAPI 的 Codex HTTP 路径会删除 `previous_response_id`。 |
| rc-balance、codex-switch、ai-proxy | 分别侧重特定服务商、账号轮换、模型映射与请求清洗。这里只需要为每站配置地址和密钥。 |

**最终选择 Go 标准库**，把转发、线路状态和只读看板放进一个可执行文件。新增站点只需在配置里追加一项。代理原样转发请求体，从响应中读取用量，不做模型映射或协议转换。

### 为什么由 Codex CLI 重试

代理自行重发 POST 需要保留完整请求体。HAProxy 的内置重试要求请求能放入单个缓冲区，长上下文很容易超出默认容量。我们用 Codex CLI 0.180.0 和本地模拟站测试时，客户端会重试 503，但没有重试直接返回的 429。因此代理先切站并记录原始 429，再向客户端返回 503。约 540 KB 的提示词也通过了切站测试。

这种方式依赖客户端的重试策略。客户端放弃重试时，当前请求仍会失败。已经开始输出的 SSE 流也无法无缝续传。

## 使用方法

复制 config.example.json 为 config.json，填入唯一站名、完整 API 根地址（通常含 /v1）、密钥和可选 dashboard。保护好明文配置。在配置目录运行 Windows 的 .\relay.exe 或 Linux 的 ./relay。自行构建用 Go 1.22+ 执行 go build -o relay .。

保留需要的线路池，至少配置一个。站名跨池唯一，历史统计按站名关联。上游 URL 应包含 API 版本前缀，例如 `https://example.com/v1`。代理拼接去掉 `/v1` 后的请求路径。每站可用 `auth` 选择 `bearer` 或 `x-api-key`。

- Codex CLI 使用 `codex_upstreams`，默认 Bearer。兼容旧字段 `upstreams`，两者并存时优先使用新数组（即使为空）。将 `base_url` 设为 `http://127.0.0.1:17891/v1`，使用 Responses HTTP/SSE，关闭 WebSocket。
- Claude Code 使用 `claude_upstreams`，默认 x-api-key。上游须支持 Anthropic Messages。设置环境变量 `ANTHROPIC_BASE_URL=http://127.0.0.1:17891` 和 `ANTHROPIC_AUTH_TOKEN=placeholder`。客户端地址末尾不加 `/v1`。

`/v1/messages` 及其子路径（含 `count_tokens`）走 Claude 池，其余 `/v1/` 路径走 Codex 池。缺少对应池时返回 404。仅限可信单用户本机。代理只检查 Authorization 非空（Claude 也接受 x-api-key），随后用站点凭据替换。其他本地进程也能使用额度。

打开 http://127.0.0.1:17891/dashboard 查看状态。401、403、429、502、503、504 或连接失败时池内切站。Codex 将 429 改为 503。Claude 还对 500、529 和流内过载、限流、认证、权限及 API 错误切站。Claude 池有多个站点时，触发切站的 HTTP 错误会移除 Retry-After 和 x-should-retry，并将 403 改为 503，保留 429。重试由客户端负责。重启回到各池首站，清空最近错误。

每五秒将每日汇总写入 stats.json。按站名和进程本地日期归集，重试单独计数。解析 JSON 或单行 SSE 数据，跳过超过 16 MiB 的记录。压缩响应、缺失 usage 或未完成的流无法保证计量。命中率分母仅含回报读取量的输入 Token。

延时从中转站收到请求开始计算。首字计至首个非空文本事件，整体计至转发结束。非流式、纯工具调用等无首字样本。站点平均值和 P95 仅统计成功请求。全站保留最近 100 条请求明细，按完成时间倒序展示。为计算各时段的精确 P95，按日保留成功请求的毫秒数，文件大小随请求量增长。新版可读取旧统计，首次写入后格式改变，回退前请恢复升级前的备份。

- Codex 输入含缓存，读取取 input_tokens_details.cached_tokens，写入取 input_tokens_details.cache_write_tokens 或 cache_creation_input_tokens。
- Claude 总输入为 input_tokens、cache_read_input_tokens 和 cache_creation_input_tokens 之和。流式响应合并 message_start 与 message_delta 的累计用量，在 message_stop 结算一次。
