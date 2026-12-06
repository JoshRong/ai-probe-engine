package com.example.aiprobeengine;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.skywalking.apm.network.language.agent.v3.SegmentObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class TraceStore {
    private final Map<String, SegmentObject> segments = new LinkedHashMap<>();
    private final int maxSegments;

    TraceStore(@Value("${probe.trace.max-segments}") int maxSegments) {
        if (maxSegments < 1) {
            throw new IllegalArgumentException("probe.trace.max-segments must be positive");
        }
        this.maxSegments = maxSegments;
    }

    synchronized void save(SegmentObject segment) {
        segments.put(segment.getTraceSegmentId(), segment);
        if (segments.size() > maxSegments) {
            var oldest = segments.keySet().iterator();
            oldest.next();
            oldest.remove();
        }
    }

    synchronized List<SegmentObject> find(String traceId) {
        return segments.values().stream()
                .filter(segment -> segment.getTraceId().equals(traceId))
                .toList();
    }

    synchronized List<String> traceIds() {
        return segments.values().stream().map(SegmentObject::getTraceId).distinct().toList();
    }

    synchronized List<SegmentObject> findByService(String service) {
        return segments.values().stream()
                .filter(segment -> segment.getService().equals(service))
                .toList();
    }
}
