package com.example.aiprobeengine;

import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.JsonNode;

@RestController
class WatchResultsController {
    private final WatchRulesReceiver rules;
    private final TraceStore traces;

    WatchResultsController(WatchRulesReceiver rules, TraceStore traces) {
        this.rules = rules;
        this.traces = traces;
    }

    @GetMapping(path = "/api/probes/watches", produces = MediaType.APPLICATION_JSON_VALUE)
    JsonNode watches(@RequestParam("service") String service) {
        try {
            return rules.listWatches(service);
        } catch (IllegalArgumentException ex) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, ex.getMessage(), ex);
        } catch (IOException | StatusRuntimeException ex) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "暂时无法读取测点规则。", ex);
        }
    }

    @GetMapping(path = "/api/probes/watch-results", produces = MediaType.APPLICATION_JSON_VALUE)
    List<WatchResult> results(@RequestParam("service") String service, @RequestParam("id") String id) {
        if (id.isBlank()) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "测点 ID 不能为空。");
        JsonNode candidate;
        try {
            candidate = rules.findWatch(service, id);
        } catch (IllegalArgumentException ex) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, ex.getMessage(), ex);
        } catch (IOException | StatusRuntimeException ex) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "暂时无法读取测点规则。", ex);
        }
        if (candidate == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "测点不存在。");
        }

        String prefix = snapshotPrefix(candidate);
        var results = new ArrayList<WatchResult>();
        // 快照没有测点 ID，通过当前定义匹配完整位置和采集项，且只扫描指定服务。
        for (var segment : traces.findByService(service)) {
            for (var span : segment.getSpansList()) {
                for (var log : span.getLogsList()) {
                    for (var entry : log.getDataList()) {
                        if ("probe.snapshot".equals(entry.getKey()) && entry.getValue().startsWith(prefix)) {
                            results.add(new WatchResult(service, id, segment.getServiceInstance(), segment.getTraceId(),
                                    segment.getTraceSegmentId(), span.getSpanId(), log.getTime(),
                                    entry.getValue().substring(prefix.length())));
                        }
                    }
                }
            }
        }
        results.sort(Comparator.comparingLong(WatchResult::timestamp).reversed());
        return results;
    }

    private static String snapshotPrefix(JsonNode candidate) {
        String location = candidate.path("class").asText() + "." + candidate.path("method").asText();
        if (candidate.has("argument")) {
            String field = candidate.path("field").asText("");
            String label = "arg[" + candidate.path("argument").asInt() + "]";
            if (!field.isEmpty()) label += "." + field;
            return location + ":entry\n" + label + " = ";
        }
        return location + ":" + candidate.path("line").asInt() + "\n"
                + candidate.path("variable").asText() + " = ";
    }

    record WatchResult(String service, String id, String serviceInstance, String traceId,
                       String traceSegmentId, int spanId, long timestamp, String value) {
    }
}
