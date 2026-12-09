package com.example.aiprobeengine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;
import tools.jackson.databind.ObjectMapper;

@RestController
class ProbeStatusController {
    private static final Logger LOGGER = LoggerFactory.getLogger(ProbeStatusController.class);
    private final ProbeStatusRegistry registry;
    private final ObjectMapper mapper;

    ProbeStatusController(ProbeStatusRegistry registry, ObjectMapper mapper) {
        this.registry = registry;
        this.mapper = mapper;
    }

    @GetMapping(path = "/api/probes/status", produces = "application/x-ndjson")
    ResponseEntity<StreamingResponseBody> statuses() {
        StreamingResponseBody snapshot = output -> {
            // 每行一条在线探针状态。没有在线探针时返回空响应体。
            var probes = registry.onlineSnapshot();
            LOGGER.info("Probe status snapshot requested: count={}", probes.size());
            for (var probe : probes) {
                output.write(mapper.writeValueAsBytes(probe));
                output.write('\n');
            }
        };
        // 空快照也必须带流媒体类型；produces 只用于请求映射。
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .contentType(MediaType.parseMediaType("application/x-ndjson")).body(snapshot);
    }
}
