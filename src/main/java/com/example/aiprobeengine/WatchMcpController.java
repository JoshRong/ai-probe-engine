package com.example.aiprobeengine;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;

@RestController
class WatchMcpController {
    private static final String VERSION = "2025-11-25";
    private static final String TOOL = "set_line_watch";
    private static final String METHOD_LOG_TOOL = "set_method_log_watch";
    private static final String FUNCTION_TOOL = "register_watch_function";
    private static final String DELETE_TOOL = "delete_watch";
    private static final String CLEAR_TOOL = "clear_watches";
    private static final List<String> REQUIRED = List.of("service", "id", "class", "method", "line", "variable");
    private final WatchRulesReceiver rules;
    private final String token;

    WatchMcpController(WatchRulesReceiver rules, @Value("${probe.mcp.token:}") String token) {
        this.rules = rules;
        this.token = token;
    }

    @GetMapping("/mcp")
    ResponseEntity<Void> stream() {
        // 本端点使用 Streamable HTTP 的单次 JSON 响应，不建立独立 SSE 流。
        return ResponseEntity.status(405).header("Allow", "POST").build();
    }

    @PostMapping(path = "/mcp", consumes = "application/json", produces = "application/json")
    ResponseEntity<?> request(@RequestBody JsonNode request,
                              @RequestHeader(value = "Authorization", defaultValue = "") String authorization,
                              @RequestHeader(value = "Origin", defaultValue = "") String origin) {
        if (!origin.isEmpty()) return ResponseEntity.status(403).build();
        if (token.isBlank()) return ResponseEntity.notFound().build();
        if (!MessageDigest.isEqual(("Bearer " + token).getBytes(StandardCharsets.UTF_8),
                authorization.getBytes(StandardCharsets.UTF_8))) {
            return ResponseEntity.status(401).header("WWW-Authenticate", "Bearer").build();
        }
        JsonNode id = request.get("id");
        String method = request.path("method").asText("");
        if (!request.isObject() || !"2.0".equals(request.path("jsonrpc").asText("")) || method.isEmpty()
                || (id != null && !(id.isTextual() || id.isIntegralNumber()))) {
            return ResponseEntity.badRequest().body(Map.of("jsonrpc", "2.0", "error",
                    Map.of("code", -32600, "message", "Invalid Request")));
        }
        // 无 ID 的通知只能确认接收，不能触发规则写入。
        if (id == null) return ResponseEntity.accepted().build();

        JsonNode params = request.path("params");
        Object result = switch (method) {
            case "initialize" -> Map.of("protocolVersion", VERSION,
                    "serverInfo", Map.of("name", "ai-probe-engine", "version", "1.0.0"),
                    "capabilities", Map.of("tools", Map.of()));
            case "ping" -> Map.of();
            case "tools/list" -> Map.of("tools", List.of(
                    Map.of("name", TOOL, "description", "新增或更新 Java 行测点。",
                            "inputSchema", Map.of("type", "object", "required", REQUIRED, "additionalProperties", false,
                                    "properties", Map.of("service", stringType(), "id", stringType(), "class", stringType(),
                                            "method", stringType(), "line", Map.of("type", "integer", "minimum", 1),
                                            "variable", stringType()))),
                    Map.of("name", "set_argument_watch", "description", "在 Java 方法入口采集指定参数或其字段。",
                            "inputSchema", Map.of("type", "object", "additionalProperties", false,
                                    "required", List.of("service", "id", "class", "method", "argument"),
                                    "properties", Map.of("service", stringType(), "id", stringType(), "class", stringType(),
                                            "method", stringType(), "argument", Map.of("type", "integer", "minimum", 0),
                                            "field", stringType()))),
                    mutationTool(METHOD_LOG_TOOL, "新增或更新方法日志观测规则。",
                            List.of("service", "id", "class", "method"),
                            Map.of("service", stringType(), "id", stringType(), "class", stringType(),
                                    "method", stringType(), "descriptor", Map.of("type", "string", "maxLength", 1024),
                                    "condition", Map.of("type", "string", "maxLength", 512))),
                    mutationTool(FUNCTION_TOOL, "为指定服务注册或更新条件函数。",
                            List.of("service", "alias", "class", "method"),
                            Map.of("service", stringType(), "alias", stringType(), "class", stringType(),
                                    "method", stringType())),
                    mutationTool(DELETE_TOOL, "按 ID 删除指定服务的测点。", List.of("service", "id"),
                            Map.of("service", stringType(), "id", stringType())),
                    mutationTool(CLEAR_TOOL, "清空指定服务的测点。", List.of("service"),
                            Map.of("service", stringType()))));
            case "tools/call" -> call(params);
            default -> null;
        };
        if (result == null) {
            return ResponseEntity.ok(Map.of("jsonrpc", "2.0", "id", id,
                    "error", Map.of("code", -32601, "message", "Method not found")));
        }
        return ResponseEntity.ok(Map.of("jsonrpc", "2.0", "id", id, "result", result));
    }

    private Map<String, ?> call(JsonNode params) {
        String tool = params.path("name").asText("");
        boolean parameterWatch = "set_argument_watch".equals(tool);
        try {
            JsonNode args = params.path("arguments");
            if (DELETE_TOOL.equals(tool) || CLEAR_TOOL.equals(tool)) {
                boolean deleteOne = DELETE_TOOL.equals(tool);
                if (!args.isObject() || args.size() != (deleteOne ? 2 : 1)) {
                    throw new IllegalArgumentException("参数不完整或包含额外字段。");
                }
                String service = text(args, "service");
                if (deleteOne) {
                    rules.deleteWatch(service, text(args, "id"));
                    return toolResult(false, "指定测点已移除。");
                }
                rules.clearWatches(service);
                return toolResult(false, "服务测点已清空。");
            }
            if (FUNCTION_TOOL.equals(tool)) {
                if (!args.isObject() || args.size() != 4) {
                    throw new IllegalArgumentException("参数不完整或包含额外字段。");
                }
                rules.registerWatchFunction(text(args, "service"), text(args, "alias"), text(args, "class"),
                        text(args, "method"));
                return toolResult(false, "函数映射已保存，等待 Agent 接收。");
            }
            if (METHOD_LOG_TOOL.equals(tool)) {
                int expected = 4 + (args.has("descriptor") ? 1 : 0) + (args.has("condition") ? 1 : 0);
                if (!args.isObject() || args.size() != expected) {
                    throw new IllegalArgumentException("参数不完整或包含额外字段。");
                }
                rules.setMethodLogWatch(text(args, "service"), text(args, "id"), text(args, "class"),
                        text(args, "method"), args.has("descriptor") ? text(args, "descriptor", 1024) : null,
                        args.has("condition") ? text(args, "condition") : null);
                return toolResult(false, "方法日志规则已保存，等待 Agent 接收。");
            }
            if (!parameterWatch && !TOOL.equals(tool)) return toolResult(true, "未知测点工具。");
            boolean hasField = args.has("field");
            int expected = parameterWatch && !hasField ? 5 : 6;
            if (!args.isObject() || args.size() != expected) throw new IllegalArgumentException("参数不完整或包含额外字段。");
            String service = text(args, "service");
            String id = text(args, "id");
            String className = text(args, "class");
            String method = text(args, "method");
            String coordinate = parameterWatch ? "argument" : "line";
            int minimum = parameterWatch ? 0 : 1;
            JsonNode position = args.path(coordinate);
            if (!position.isIntegralNumber() || !position.canConvertToInt() || position.asInt() < minimum) {
                throw new IllegalArgumentException(coordinate + " 必须为不小于 " + minimum + " 的整数。");
            }
            if (parameterWatch) {
                rules.setArgumentWatch(service, id, className, method, position.asInt(),
                        hasField ? text(args, "field") : null);
            } else {
                rules.setLineWatch(service, id, className, method, position.asInt(), text(args, "variable"));
            }
            return toolResult(false, "规则已保存，等待 Agent 接收。");
        } catch (IllegalArgumentException ex) {
            return toolResult(true, ex.getMessage());
        } catch (IOException | RuntimeException ex) {
            return toolResult(true, "无法读取或保存该服务的测点规则，请检查引擎配置。");
        }
    }

    private static String text(JsonNode args, String key) {
        return text(args, key, 512);
    }

    private static String text(JsonNode args, String key, int limit) {
        JsonNode value = args.path(key);
        if (!value.isTextual() || value.asText().isBlank() || value.asText().length() > limit) {
            throw new IllegalArgumentException(key + " 必须是非空字符串，最长 " + limit + " 字符。");
        }
        return value.asText();
    }

    private static Map<String, String> stringType() {
        return Map.of("type", "string");
    }

    private static Map<String, ?> mutationTool(String name, String description, List<String> required,
                                               Map<String, ?> properties) {
        return Map.of("name", name, "description", description, "inputSchema",
                Map.of("type", "object", "required", required, "additionalProperties", false,
                        "properties", properties));
    }

    private static Map<String, ?> toolResult(boolean error, String message) {
        return Map.of("isError", error, "content", List.of(Map.of("type", "text", "text", message)));
    }
}

