## 2026-11-30 | 任务：为 DeepSeek 翻译增加耗时诊断日志

**Links:** none

### 执行上下文

- **Agent Name:** `Unknown`
- **Model:** `Unknown`
- **Environment:** `macOS 15.5 / Xcode Unknown (CommandLineTools only)`

### 用户请求

DeepSeek 翻译有时回复很慢，原因不明，希望增加尽可能详细的日志用于分析。

### 变更

- 新增 `DeepSeekStreamLogger`，对单次请求按阶段记录时间戳：请求构建、响应头、首个响应字节、
  首个 reasoning 增量、首个可见 token、结束原因、`[DONE]`、失败与取消。
- 记录请求形态：模型、`thinking`/`reasoning_effort`、query type、各消息角色与字符数、请求体
  字节数、空闲超时；不记录 API Key 和完整提示词。
- 记录响应头诊断字段（`x-request-id`、`server-timing`、`cf-ray`、限流余量等）。
- 记录 SSE 节奏：事件间隔超过 1 秒、每 3 秒进度心跳、结束后的总耗时、字符速率和最大间隔。
- 非 2xx 响应会读取最多 4 KB 错误体并写入日志，同时保留在 `QueryError.errorDataMessage`。
- `DeepSeekStreamChunk` 扩展解码 `reasoning_content`、`finish_reason` 与 `usage`，用于区分
  “隐藏推理耗时”和“可见输出耗时”。
- 将上述代码接入 `contentStreamTranslate` 的构建、请求、解析和错误路径。

### 设计意图

“回复慢”在用户侧是同一现象，但来源完全不同：网络握手、服务端排队、隐藏 reasoning、逐字
节奏过慢、或 60 秒空闲超时导致的截断。统一用一次请求的起点计算累计时间和相邻事件间隔，
就能在单一日志文件里把这些情况区分开，而不需要用户复述时间点。

日志只记录元数据和截断片段，避免泄露密钥与用户原文；统计状态由消费响应体的单任务持有，
锁仅保护日志输出本身。

### 验证

- `swiftc -parse -swift-version 5`（两个改动文件）：通过。
- 用桩代码对 `DeepSeekStreamLogger` 与请求构建、错误体读取路径执行 `swiftc -typecheck`：通过。
- 用代表性 SSE 片段（content / reasoning / finish+usage / `[DONE]` / `: keep-alive` /
  `event: ping`）验证事件分类：分类正确。
- `plutil -lint Easydict.xcodeproj/project.pbxproj`：通过。
- `git diff --check`：通过。
- 未运行：`xcodebuild build` 与 `xcodebuild test`，当前环境仅安装 Command Line Tools，
  没有 Xcode，也没有 Alamofire/OpenAI 等依赖的编译产物。

### 受影响文件

- `Easydict/Swift/Service/DeepSeek/DeepSeekService.swift`
- `Easydict/Swift/Service/DeepSeek/DeepSeekStreamLogger.swift`
- `Easydict.xcodeproj/project.pbxproj`

### 后续事项

- 需要在装有 Xcode 的环境中执行一次 `xcodebuild build` 确认编译，再用真实查询核对日志可读性。
- 日志通过既有 `logInfo`/`logWarn` 输出，可在菜单 `Help > Log Directory` 查看；
  Release 构建的日志级别为 `DDLogLevelInfo`，本次新增行均为 Info/Warn，均会落盘。
- 若确认“慢”主要来自隐藏 reasoning，可考虑在设置中默认关闭 reasoning 或提示用户调整。
