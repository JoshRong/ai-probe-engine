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

等待 Agent 上报后，打开 [链路查询页面](http://127.0.0.1:8080/)。点击「刷新」读取最新列表，选择 Trace 查看 Span、耗时和异常状态。也可以使用以下命令查询。

```powershell
$traces = Invoke-RestMethod http://127.0.0.1:8080/api/traces
Invoke-RestMethod "http://127.0.0.1:8080/api/traces/$($traces[0])" | ConvertTo-Json -Depth 20
```

`GET /api/traces/{traceId}` 返回该 Trace 在接收端保留的 Segment 数组，其中包含 Span、父级引用、标签和日志等 Agent 实际上报的字段。找不到 Trace 时返回 HTTP 404。

默认在内存中保留最多 1000 个 Segment，同一 Segment ID 的重试会覆盖已有记录。达到上限时按首次接收顺序淘汰，应用重启后数据清空。可配置 `probe.trace.max-segments`、`probe.grpc.host`、`probe.grpc.port` 和 Spring Boot 的 `server.address`、`server.port`。接收端使用明文 gRPC，当前原型覆盖链路采集、查询和实例管理应答。

`.\mvnw.cmd test` 可验证从 gRPC 流式上报到 HTTP 查询的完整路径。

## 排查一次请求

选中 Trace 后，页面按父 Span 和跨 Segment 引用重建调用树。右侧时间轴以最早的 Span 为起点。展开任一 Span 可查看请求参数、业务结果、HTTP 或数据库标签，以及 Agent 随 Span 上报的异常栈和其他事件。若引用指向尚未接收或已淘汰的 Span，页面会标出缺失的父节点。

## Java Agent 接入

Java 探针的安装、配置和运行时观察点说明统一维护在 [ai-probe-java-agent](../ai-probe-java-agent/README.md)。

本项目接收并展示 Agent 上报的 Span。展开 Span 后可以查看 `arg.*` 请求参数、`db.*` 数据库标签、`biz.*` 业务结果和 `probe.snapshot` 行间变量快照。重定向后的浏览器请求单独出现在 Trace 列表中。

### 通过 gRPC 集中发布观察点

[demo-app.json 示例](examples/demo-app.json)同时演示三种采集。用 `argument: 0` 采集 `create` 的第一个参数 `title`，加上 `field: "title"` 读取 `save` 第一个对象参数的字段，再用 `line: 70` 和 `variable: "task.id"` 采集该行执行前的值。该示例针对待办应用。其他服务应在自己的规则文件里填写实际的类、方法和行号。

接收端的同一 gRPC 端口同时提供 Trace 上报和观察点推送。新版 Agent 使用双向流 `/aiprobe.v1.WatchRulesService/Subscribe`。建立连接时发送一个包含 SkyWalking 服务名 `service_name` 的 `google.protobuf.Struct`。接收端发送包含完整 JSON 的 `google.protobuf.StringValue`。旧版 Agent 仍可使用一元 RPC `GetRules`。

1. 从接收端项目根目录启动应用。IDE 的运行配置也应把 Working directory 设为项目根目录。
2. 安装新版 Java Agent 插件。例如业务 JVM 设置 `-Dskywalking.agent.service_name=demo-app` 时，接收端会在首次订阅后自动创建 `config/demo-app.json`，内容为 `{"candidates":[],"active":null}`。已有文件由接收端直接读取，多个同名服务实例共享该文件。
3. 在接收端的服务规则文件中修改 `active` 并保存。接收端约每秒检查文件，只在连接建立或有效内容变化时推送。Agent 断线后会自动重连，以接收端当时的文件为准。Agent 无需报告规则版本或回执。

服务名须以字母或数字开头，可包含字母、数字、点、下划线和连字符，最多 128 个字符。Windows 保留文件名不可用，大小写不同的服务名在不区分大小写的文件系统上可能指向同一文件。每个 JSON 上限为 256 KiB。

只需编辑接收端规则。Agent 会把通过校验的远端 JSON 保存到本地 `config/watch-rules.json`，或保存到 `-Dai.probe.watch.file` 指定的位置。启用 [Agent 运行时重转换](../ai-probe-java-agent/README.md#空配置启动后在线新增测点)后，可以在线新增、移动或关闭测点。普通模式下，新增或修改的候选点在业务 JVM 下次启动时安装。空规则会关闭快照。

多个服务共用同一 Agent 安装目录时，为各服务指定独立的本地规则文件。设置 `-Dai.probe.watch.remote=false` 可改用 Agent 本地文件轮询。

### 删除和清空测点

向 `POST /mcp` 发送 JSON-RPC `tools/call` 请求，并使用配置中的 `probe.mcp.token` 作为 Bearer Token。工具的 `params` 如下。

| 工具 | `arguments` 示例 | 行为 |
| --- | --- | --- |
| `delete_watch` | `{"service":"demo-app","id":"task-id"}` | 删除对应候选测点，并从 `active` 中移除该 ID。 |
| `clear_watches` | `{"service":"demo-app"}` | 将指定服务的 `candidates` 置为空数组，`active` 设为 `null`。 |

两种操作均可安全重试。规则写入后，已连接的 Agent 会通过现有订阅收到更新。

### TUI 查询测点结果

`GET /api/probes/watch-results?service=demo-app&id=task-id` 返回按采集时间倒序排列的 JSON 数组。每条记录包含 `service`、`id`、`serviceInstance`、`traceId`、`traceSegmentId`、`spanId`、毫秒时间戳 `timestamp` 和快照字符串 `value`。测点存在但无匹配快照时返回 `200 []`，服务规则文件或测点不存在时返回 `404`。

查询使用当前测点定义匹配内存中的 `probe.snapshot`。Agent 上报的快照只包含采集位置和变量或参数标签。若同一服务的多个 ID 使用相同的采集定义，查询会返回相同的快照。改动测点的采集定义后，查询按新定义匹配。

### 按指定方法采集

页面在 Span 明细的「请求参数」区展示以 `arg.` 开头的标签。已上报的 Trace 只能显示它原本包含的字段。

以待办示例为例，[采集规则](examples/task-method-arguments.xml) 将 `TaskController.delete(long id)` 和 `TaskController.edit(long id, Model model)` 的第一个参数上报为 `arg.id`。在被监控应用使用的 SkyWalking Java Agent 目录中，把 `optional-plugins/apm-customize-enhance-plugin-*.jar` 复制到 `plugins/`。然后在被监控应用的 JVM 参数中加入以下配置并重启。

```text
-Dskywalking.plugin.customize.enhance_file=I:/java-workspace/ai-probe-engine/examples/task-method-arguments.xml
```

打开一个已有待办事项的编辑页，再刷新链路页面。新 Trace 的 `TaskController.edit` Span 会显示该待办事项的 `id`。配置其他方法时，按实际签名填写规则，并仅选择需要观察的参数字段。[SkyWalking Agent 自定义增强文档](https://skywalking.apache.org/docs/skywalking-java/v9.5.0/en/setup/service-agent/java-agent/customize-enhance-trace/)
