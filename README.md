# AI Probe Engine

Spring Boot 直接接收 SkyWalking Java Agent 通过 gRPC 上报的 Trace Segment，无需启动 SkyWalking OAP。接收端使用 [Apache SkyWalking v10.1.0 协议定义](https://github.com/apache/skywalking-data-collect-protocol/tree/v10.1.0)，支持流式 `collect` 和批量 `collectInSync`，并应答实例属性上报和心跳。

## 本地启动

使用 JDK 17 或以上版本。在 PowerShell 中运行以下命令，启动接收端。

```powershell
.\mvnw.cmd spring-boot:run
```

默认 gRPC 地址为 `127.0.0.1:11800`，HTTP 查询地址为 `127.0.0.1:8080`。用 SkyWalking Java Agent 启动一个监听其他 HTTP 端口的 Java 应用，访问该应用的一个受 Agent 插件支持的接口。

```powershell
java "-javaagent:C:/skywalking-agent/skywalking-agent.jar" "-Dskywalking.agent.service_name=demo-app" "-Dskywalking.collector.backend_service=127.0.0.1:11800" -jar demo-app.jar --server.port=8081
```

等待 Agent 上报后，查询 Trace ID 和详情。

```powershell
$traces = Invoke-RestMethod http://127.0.0.1:8080/api/traces
Invoke-RestMethod "http://127.0.0.1:8080/api/traces/$($traces[0])" | ConvertTo-Json -Depth 20
```

`GET /api/traces/{traceId}` 返回该 Trace 在接收端保留的 Segment 数组，其中包含 Span、父级引用、标签和日志等 Agent 实际上报的字段。找不到 Trace 时返回 HTTP 404。

默认在内存中保留最多 1000 个 Segment，同一 Segment ID 的重试会覆盖已有记录。达到上限时按首次接收顺序淘汰，应用重启后数据清空。可配置 `probe.trace.max-segments`、`probe.grpc.host`、`probe.grpc.port` 和 Spring Boot 的 `server.address`、`server.port`。接收端使用明文 gRPC，当前原型覆盖链路采集、查询和实例管理应答。

`.\mvnw.cmd test` 可验证从 gRPC 流式上报到 HTTP 查询的完整路径。
