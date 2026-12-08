package com.example.aiprobeengine;

import io.grpc.stub.StreamObserver;
import java.util.regex.Pattern;
import org.apache.skywalking.apm.network.common.v3.Commands;
import org.apache.skywalking.apm.network.logging.v3.LogData;
import org.apache.skywalking.apm.network.logging.v3.LogReportServiceGrpc;
import org.springframework.stereotype.Component;

@Component
class WatchLogReceiver extends LogReportServiceGrpc.LogReportServiceImplBase {
    private static final Pattern WATCH_PREFIX = Pattern.compile("^\\[probe-watch=([0-9a-fA-F-]{36})\\] ");
    private final WatchLogStore store;

    WatchLogReceiver(WatchLogStore store) {
        this.store = store;
    }

    @Override
    public StreamObserver<LogData> collect(StreamObserver<Commands> response) {
        return new StreamObserver<>() {
            private String service = "";
            private String instance = "";

            @Override
            public void onNext(LogData log) {
                // SkyWalking 流允许后续消息省略服务和实例，沿用当前流中的值。
                if (!log.getService().isEmpty() && !log.getService().equals(service)) {
                    service = log.getService();
                    instance = "";
                }
                if (!log.getServiceInstance().isEmpty()) instance = log.getServiceInstance();
                if (service.isEmpty() || !log.getBody().hasText()) return;

                String text = log.getBody().getText().getText();
                String watchId = "";
                String ruleId = "";
                // Agent 同时上报调用 ID 和规则 ID，按规则查询不依赖日志正文。
                for (var tag : log.getTags().getDataList()) {
                    if ("watchId".equals(tag.getKey()) && WatchLogStore.isWatchId(tag.getValue())) {
                        watchId = tag.getValue();
                    } else if ("watchRuleId".equals(tag.getKey())) {
                        ruleId = tag.getValue();
                    }
                }
                var prefix = WATCH_PREFIX.matcher(text);
                if (prefix.find() && WatchLogStore.isWatchId(prefix.group(1))) {
                    if (watchId.isEmpty()) watchId = prefix.group(1);
                    text = text.substring(prefix.end());
                }
                if (!watchId.isEmpty()) {
                    long timestamp = log.getTimestamp() > 0 ? log.getTimestamp() : System.currentTimeMillis();
                    store.add(watchId, ruleId, timestamp, service, instance, log.getTraceContext().getTraceId(), text);
                }
            }

            @Override
            public void onError(Throwable error) {
                // 日志已逐条入库，断流时没有待提交的缓冲。
            }

            @Override
            public void onCompleted() {
                GrpcReceiver.acknowledge(response);
            }
        };
    }
}
