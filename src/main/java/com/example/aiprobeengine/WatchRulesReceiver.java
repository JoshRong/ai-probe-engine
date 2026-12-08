package com.example.aiprobeengine;

import com.google.protobuf.StringValue;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import io.grpc.BindableService;
import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@Component
class WatchRulesReceiver implements BindableService {
    private static final Logger LOGGER = LoggerFactory.getLogger(WatchRulesReceiver.class);
    private static final String SERVICE = "aiprobe.v1.WatchRulesService";
    private static final int MAX_RULE_BYTES = 256 * 1024;
    private static final String EMPTY_RULES = """
            {
              "candidates": [],
              "active": null
            }
            """;
    private static final Pattern SERVICE_NAME = Pattern.compile(
            "(?i)(?!(?:CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9])(?:\\.|$))[a-z0-9][a-z0-9._-]{0,127}");
    private static final String IDENTIFIER = "[A-Za-z_$][A-Za-z0-9_$]*";
    private static final Pattern FUNCTION_ALIAS = Pattern.compile(IDENTIFIER + ":" + IDENTIFIER);
    private static final Pattern FUNCTION_CLASS = Pattern.compile(IDENTIFIER + "(\\." + IDENTIFIER + ")+");
    private static final Pattern FUNCTION_METHOD = Pattern.compile(IDENTIFIER);
    private static final String FIELD_DESCRIPTOR = "\\[*(?:[ZBCSIJFD]|L[^.;\\[()]+;)";
    private static final Pattern METHOD_DESCRIPTOR =
            Pattern.compile("\\((?:" + FIELD_DESCRIPTOR + ")*\\)(?:V|" + FIELD_DESCRIPTOR + ")");
    private static final MethodDescriptor<Struct, StringValue> GET_RULES =
            method("GetRules", MethodDescriptor.MethodType.UNARY);
    private static final MethodDescriptor<Struct, StringValue> SUBSCRIBE =
            method("Subscribe", MethodDescriptor.MethodType.BIDI_STREAMING);

    private final Path configDirectory = Path.of(System.getProperty("user.dir"), "config");
    private final JsonMapper json = JsonMapper.builder()
            .enable(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    private final ScheduledThreadPoolExecutor publisher = new ScheduledThreadPoolExecutor(2, task -> {
        Thread thread = new Thread(task, "probe-watch-publisher");
        thread.setDaemon(true);
        return thread;
    });

    WatchRulesReceiver() {
        publisher.setRemoveOnCancelPolicy(true);
    }

    @PreDestroy
    void close() {
        publisher.shutdownNow();
    }

    private static MethodDescriptor<Struct, StringValue> method(String name, MethodDescriptor.MethodType type) {
        return MethodDescriptor.<Struct, StringValue>newBuilder()
                .setType(type)
                .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, name))
                .setRequestMarshaller(ProtoUtils.marshaller(Struct.getDefaultInstance()))
                .setResponseMarshaller(ProtoUtils.marshaller(StringValue.getDefaultInstance()))
                .build();
    }

    @Override
    public ServerServiceDefinition bindService() {
        return ServerServiceDefinition.builder(SERVICE)
                .addMethod(GET_RULES, ServerCalls.asyncUnaryCall(this::getRules))
                .addMethod(SUBSCRIBE, ServerCalls.asyncBidiStreamingCall(this::subscribe))
                .build();
    }

    private StreamObserver<Struct> subscribe(StreamObserver<StringValue> response) {
        var output = (ServerCallStreamObserver<StringValue>) response;
        var subscription = new Subscription(output);
        output.setOnCancelHandler(subscription::stop);
        return subscription;
    }

    private final class Subscription implements StreamObserver<Struct> {
        private final ServerCallStreamObserver<StringValue> output;
        private ScheduledFuture<?> delivery;
        private boolean stopped;
        private String lastSent;

        private Subscription(ServerCallStreamObserver<StringValue> output) {
            this.output = output;
        }

        @Override
        public synchronized void onNext(Struct request) {
            if (stopped || delivery != null) {
                return;
            }
            String serviceName = serviceName(request);
            if (!SERVICE_NAME.matcher(serviceName).matches()) {
                stop();
                fail(output, Status.INVALID_ARGUMENT, "Service name cannot be used as a rule file name");
                return;
            }
            Path ruleFile = configDirectory.resolve(serviceName + ".json");
            delivery = publisher.scheduleWithFixedDelay(() -> publish(ruleFile), 0, 1, TimeUnit.SECONDS);
        }

        private synchronized void publish(Path ruleFile) {
            if (stopped || output.isCancelled() || !output.isReady()) {
                return;
            }
            try {
                String content = lastSent == null ? readOrInitialize(ruleFile) : readRules(ruleFile);
                // 连接建立时发送当前规则。之后只推送有效的最新内容，断线重连重新读取文件。
                if (!content.equals(lastSent) && isValidRules(content)) {
                    output.onNext(StringValue.of(content));
                    lastSent = content;
                }
            } catch (IOException | StatusRuntimeException ex) {
                // 文件编辑期间可能暂时不可读，保留连接并在下一轮重新检查。
            } catch (RuntimeException ex) {
                stop();
                if (!output.isCancelled()) {
                    fail(output, Status.INTERNAL, "Could not push watch rules");
                }
            }
        }

        @Override
        public void onError(Throwable error) {
            stop();
        }

        @Override
        public synchronized void onCompleted() {
            if (!stopped) {
                stop();
                output.onCompleted();
            }
        }

        private synchronized void stop() {
            stopped = true;
            if (delivery != null) {
                delivery.cancel(false);
            }
        }
    }

    private void getRules(Struct request, StreamObserver<StringValue> response) {
        String serviceName = serviceName(request);
        if (!SERVICE_NAME.matcher(serviceName).matches()) {
            fail(response, Status.INVALID_ARGUMENT, "Service name cannot be used as a rule file name");
            return;
        }
        String content;
        try {
            content = readOrInitialize(configDirectory.resolve(serviceName + ".json"));
        } catch (StatusRuntimeException ex) {
            response.onError(ex);
            return;
        } catch (IOException ex) {
            fail(response, Status.UNAVAILABLE, "Could not read watch rules file");
            return;
        }
        if (!isValidRules(content)) {
            fail(response, Status.FAILED_PRECONDITION, "Expected valid watch rules JSON with candidates and active");
            return;
        }
        response.onNext(StringValue.of(content));
        response.onCompleted();
    }

    private static String serviceName(Struct request) {
        return request.getFieldsOrDefault("service_name", Value.getDefaultInstance()).getStringValue();
    }

    private String readOrInitialize(Path ruleFile) throws IOException {
        try {
            return readRules(ruleFile);
        } catch (NoSuchFileException ex) {
            return initializeRules(ruleFile);
        }
    }

    private synchronized String initializeRules(Path ruleFile) throws IOException {
        Files.createDirectories(configDirectory);
        try {
            // 初次连接只创建空规则，首次创建者不能覆盖已有服务配置。
            Files.writeString(ruleFile, EMPTY_RULES, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            LOGGER.info("Created watch rules file {}", ruleFile);
            return EMPTY_RULES;
        } catch (FileAlreadyExistsException ex) {
            return readRules(ruleFile);
        }
    }

    private String readRules(Path ruleFile) throws IOException {
        // 每次拉取都读取当前文件，配置发布后无需重启接收端。
        try (var input = Files.newInputStream(ruleFile, LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(MAX_RULE_BYTES + 1);
            if (bytes.length > MAX_RULE_BYTES) {
                throw Status.RESOURCE_EXHAUSTED.withDescription("Watch rules exceed 256 KiB").asRuntimeException();
            }
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        }
    }

    private boolean isValidRules(String content) {
        try {
            validateDocument(json.readTree(content));
            return true;
        } catch (RuntimeException ex) {
            return false;
        }
    }

    synchronized void setLineWatch(String service, String id, String className, String method,
                                   int line, String variable) throws IOException {
        validateValuePath(variable);
        saveWatch(service, id, method, json.createObjectNode().put("id", id).put("class", className)
                .put("method", method).put("line", line).put("variable", variable));
    }

    synchronized void setArgumentWatch(String service, String id, String className, String method,
                                       int argument, String field) throws IOException {
        var candidate = json.createObjectNode().put("id", id).put("class", className)
                .put("method", method).put("argument", argument);
        if (field != null) {
            validateValuePath(field);
            candidate.put("field", field);
        }
        saveWatch(service, id, method, candidate);
    }

    private static void validateValuePath(String path) {
        if (!path.matches("[\\p{javaJavaIdentifierStart}][\\p{javaJavaIdentifierPart}]*"
                + "(\\.[\\p{javaJavaIdentifierStart}][\\p{javaJavaIdentifierPart}]*){0,2}")) {
            throw new IllegalArgumentException("变量或字段路径不符合规则要求。");
        }
    }

    synchronized void deleteWatch(String service, String id) throws IOException {
        Path file = ruleFile(service);
        try {
            var document = parseEditableRules(readRules(file));
            var candidates = (ArrayNode) document.path("candidates");
            boolean removed = false;
            for (int index = candidates.size() - 1; index >= 0; index--) {
                if (id.equals(candidates.get(index).path("id").asText(""))) {
                    candidates.remove(index);
                    removed = true;
                }
            }
            if (removed) {
                // 删除候选测点时移除对应的激活 ID，保留其余测点的启停状态。
                var active = document.path("active");
                if (active.isArray()) {
                    var selection = json.createArrayNode();
                    for (var entry : active) {
                        if (!id.equals(entry.asText())) selection.add(entry);
                    }
                    document.set("active", selection);
                } else if (active.isTextual() && id.equals(active.asText())) {
                    document.putNull("active");
                }
                writeRules(file, document);
            }
        } catch (NoSuchFileException ex) {
            // 服务还没有规则文件，删除请求可以安全重试。
        }
    }

    synchronized void clearWatches(String service) throws IOException {
        Path file = ruleFile(service);
        try {
            var document = parseEditableRules(readRules(file));
            // 候选和激活列表作为一份规则保存，Agent 会在下一次推送时关闭采集。
            document.putArray("candidates");
            document.putNull("active");
            writeRules(file, document);
        } catch (NoSuchFileException ex) {
            // 服务还没有配置测点，无需创建规则文件。
        }
    }

    JsonNode listWatches(String service) throws IOException {
        Path file = ruleFile(service);
        try {
            return parseEditableRules(readRules(file));
        } catch (NoSuchFileException ex) {
            // 只读查询不会创建规则文件。
            return json.readTree(EMPTY_RULES);
        }
    }

    JsonNode findWatch(String service, String id) throws IOException {
        Path file = ruleFile(service);
        try {
            for (var candidate : parseEditableRules(readRules(file)).path("candidates")) {
                if (id.equals(candidate.path("id").asText(""))) return candidate;
            }
        } catch (NoSuchFileException ex) {
            return null;
        }
        return null;
    }

    private Path ruleFile(String service) {
        if (!SERVICE_NAME.matcher(service).matches()) {
            throw new IllegalArgumentException("服务名不符合规则要求。");
        }
        return configDirectory.resolve(service + ".json");
    }

    private ObjectNode parseEditableRules(String content) {
        JsonNode document = json.readTree(content);
        validateDocument(document);
        return (ObjectNode) document;
    }

    private static void validateDocument(JsonNode document) {
        if (document == null || !document.isObject() || !document.path("candidates").isArray()
                || !document.has("active") || document.size() != (document.has("functions") ? 3 : 2)) {
            throw new IllegalArgumentException("规则必须包含 candidates、active 和可选的 functions。");
        }
        if (document.has("functions")) {
            var functions = document.path("functions");
            if (!functions.isObject()) throw new IllegalArgumentException("functions 必须是对象。");
            for (var entry : functions.properties()) {
                validateFunction(entry.getKey(), entry.getValue());
            }
        }
        Set<String> ids = new HashSet<>();
        for (var candidate : document.path("candidates")) {
            String id = requiredText(candidate, "id");
            requiredText(candidate, "class");
            String method = requiredText(candidate, "method");
            if (method.startsWith("<") || !ids.add(id)) {
                throw new IllegalArgumentException("测点方法无效或 ID 重复。");
            }
            if (candidate.has("kind")) {
                validateMethodWatch(candidate);
            }
        }
        var active = document.path("active");
        if (active.isArray()) {
            for (var item : active) validateActive(item, ids);
        } else if (!active.isNull()) {
            validateActive(active, ids);
        }
    }

    private static void validateActive(JsonNode active, Set<String> ids) {
        if (!active.isTextual() || !ids.contains(active.asText())) {
            throw new IllegalArgumentException("active 必须引用已有测点 ID。");
        }
    }

    private static void validateMethodWatch(JsonNode candidate) {
        int expected = 4 + (candidate.has("descriptor") ? 1 : 0) + (candidate.has("condition") ? 1 : 0);
        if (!"methodLogs".equals(requiredText(candidate, "kind")) || candidate.size() != expected) {
            throw new IllegalArgumentException("methodLogs 测点包含未知字段。");
        }
        if (candidate.has("descriptor")) {
            String descriptor = requiredText(candidate, "descriptor");
            if (descriptor.length() > 1024 || !METHOD_DESCRIPTOR.matcher(descriptor).matches()) {
                throw new IllegalArgumentException("descriptor 必须是 JVM 方法描述符，最长 1024 字符。");
            }
        }
        if (candidate.has("condition") && requiredText(candidate, "condition").length() > 512) {
            throw new IllegalArgumentException("condition 最长 512 字符。");
        }
    }

    private static void validateFunction(String alias, JsonNode function) {
        if (!FUNCTION_ALIAS.matcher(alias).matches() || !function.isObject() || function.size() != 2
                || !FUNCTION_CLASS.matcher(requiredText(function, "class")).matches()
                || !FUNCTION_METHOD.matcher(requiredText(function, "method")).matches()) {
            throw new IllegalArgumentException("函数映射必须包含合法别名、类全名和无参静态方法名。");
        }
    }

    private static String requiredText(JsonNode node, String key) {
        var value = node.path(key);
        if (!value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException(key + " 必须为非空字符串。");
        }
        return value.asText();
    }

    synchronized void setMethodLogWatch(String service, String id, String className, String method,
                                        String descriptor, String condition) throws IOException {
        var candidate = json.createObjectNode().put("id", id).put("class", className)
                .put("method", method).put("kind", "methodLogs");
        if (descriptor != null) candidate.put("descriptor", descriptor);
        if (condition != null) candidate.put("condition", condition);
        validateMethodWatch(candidate);
        saveWatch(service, id, method, candidate);
    }

    synchronized void registerWatchFunction(String service, String alias, String className,
                                            String method) throws IOException {
        var function = json.createObjectNode().put("class", className).put("method", method);
        validateFunction(alias, function);
        Path file = ruleFile(service);
        var document = parseEditableRules(readOrInitialize(file));
        // 函数表和候选点保存在同一份服务规则，gRPC 会把完整文件发给 Agent。
        var functions = document.has("functions") ? (ObjectNode) document.path("functions")
                : document.putObject("functions");
        functions.set(alias, function);
        writeRules(file, document);
    }

    private void saveWatch(String service, String id, String method, ObjectNode candidate) throws IOException {
        if (method.startsWith("<")) throw new IllegalArgumentException("方法名不符合规则要求。");
        Path file = ruleFile(service);
        var document = parseEditableRules(readOrInitialize(file));
        var candidates = (ArrayNode) document.path("candidates");
        var active = document.path("active");
        int index = 0;
        while (index < candidates.size() && !id.equals(candidates.get(index).path("id").asText(""))) index++;
        if (index < candidates.size()) candidates.set(index, candidate);
        else candidates.add(candidate);

        var selection = json.createArrayNode();
        if (active.isArray()) selection.addAll((ArrayNode) active);
        else if (active.isTextual()) selection.add(active.asText());
        boolean selected = false;
        for (var entry : selection) {
            if (id.equals(entry.asText())) selected = true;
        }
        if (!selected) selection.add(id);
        document.set("active", selection);
        writeRules(file, document);
        LOGGER.info("Saved watch rule over MCP: service={}", service);
    }

    private void writeRules(Path file, ObjectNode document) throws IOException {
        validateDocument(document);
        byte[] updated = json.writerWithDefaultPrettyPrinter().writeValueAsBytes(document);
        if (updated.length > MAX_RULE_BYTES) throw new IllegalArgumentException("规则文件超过 256 KiB。");
        // 原子替换保证轮询线程只能看到旧版或完整新版，不会推送半写入文件。
        Path temporary = Files.createTempFile(configDirectory, ".watch-mcp-", ".tmp");
        try {
            Files.write(temporary, updated);
            Files.move(temporary, file, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static void fail(StreamObserver<StringValue> response, Status status, String description) {
        response.onError(status.withDescription(description).asRuntimeException());
    }
}
