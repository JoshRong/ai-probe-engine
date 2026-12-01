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
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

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
                if (!content.equals(lastSent) && isValidJson(content)) {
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
        if (!isValidJson(content)) {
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

    private String initializeRules(Path ruleFile) throws IOException {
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

    private boolean isValidJson(String content) {
        try {
            var rules = json.readTree(content);
            return rules != null && rules.isObject() && rules.path("candidates").isArray() && rules.has("active");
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

    private void saveWatch(String service, String id, String method,
                           tools.jackson.databind.node.ObjectNode candidate) throws IOException {
        if (!SERVICE_NAME.matcher(service).matches() || method.startsWith("<")) {
            throw new IllegalArgumentException("服务名或方法名不符合规则要求。");
        }
        Path file = configDirectory.resolve(service + ".json");
        String content = readOrInitialize(file);
        if (!isValidJson(content)) throw new IllegalArgumentException("已有规则格式无效。");
        var document = (tools.jackson.databind.node.ObjectNode) json.readTree(content);
        var candidates = (tools.jackson.databind.node.ArrayNode) document.path("candidates");
        var active = document.path("active");
        if (document.size() != 2 || !(active.isArray() || active.isNull() || active.isTextual())) {
            throw new IllegalArgumentException("已有规则格式无效。");
        }
        int index = 0;
        while (index < candidates.size() && !id.equals(candidates.get(index).path("id").asText(""))) index++;
        if (index < candidates.size()) candidates.set(index, candidate);
        else candidates.add(candidate);

        var selection = json.createArrayNode();
        if (active.isArray()) selection.addAll((tools.jackson.databind.node.ArrayNode) active);
        else if (active.isTextual()) selection.add(active.asText());
        boolean selected = false;
        for (var entry : selection) {
            if (id.equals(entry.asText())) selected = true;
        }
        if (!selected) selection.add(id);
        document.set("active", selection);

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
        LOGGER.info("Saved watch rule over MCP: service={}", service);
    }

    private static void fail(StreamObserver<StringValue> response, Status status, String description) {
        response.onError(status.withDescription(description).asRuntimeException());
    }
}
