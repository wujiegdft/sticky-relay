# Sticky Relay

面向 Codex CLI 的轻量 Go 反向代理。上游失败时切换线路，后续请求沿用当前线路。内置只读看板，显示最近故障和 Token 缓存命中率。

复制 config.example.json 为 config.json，填入唯一站名、完整 API 根地址（通常含 /v1）、密钥和可选 dashboard。保护好明文配置。在配置目录运行 Windows 的 .\relay.exe 或 Linux 的 ./relay。自行构建用 Go 1.22+ 执行 go build -o relay .。

Codex 的 base_url 设为 http://127.0.0.1:8080/v1，使用 Responses HTTP/SSE，关闭 WebSocket。客户端可使用占位 Key。仅限可信单用户本机，程序只检查 Authorization 非空，其他本地进程也能使用额度。

打开 http://127.0.0.1:8080/dashboard 查看状态。401、403、429、502、503、504 或连接失败时全局切到下一站。429 改为 503，客户端负责重试。所有站点都失败时仍循环，直到客户端停止。重启回到首站，清空最近错误。

每五秒将每日汇总写入 stats.json。按站名和进程本地日期归集，重试单独计数。只解析 Responses JSON 或单行 SSE 完成事件，超过 16 MiB 的单条记录、压缩响应或缺失 usage 时不计 Token。读取取 input_tokens_details.cached_tokens，写入取 input_tokens_details.cache_write_tokens 或 cache_creation_input_tokens。命中率分母仅含回报读取量的输入 Token。
