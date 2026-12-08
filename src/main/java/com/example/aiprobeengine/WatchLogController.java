package com.example.aiprobeengine;

import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
class WatchLogController {
    private final WatchLogStore store;

    WatchLogController(WatchLogStore store) {
        this.store = store;
    }

    @GetMapping("/api/probes/watch-calls")
    List<WatchLogStore.Call> calls() {
        return store.calls();
    }

    @GetMapping("/api/probes/watch-rule-calls")
    List<WatchLogStore.Call> ruleCalls(@RequestParam("service") String service, @RequestParam("id") String id) {
        if (service.isBlank() || id.isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "服务和规则 ID 不能为空。");
        }
        return store.calls(service, id);
    }

    @GetMapping("/api/probes/watch-logs")
    List<WatchLogStore.Entry> logs(@RequestParam(name = "watchId", required = false) String watchId) {
        if (watchId != null && !WatchLogStore.isWatchId(watchId)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "watchId 必须是有效的 UUID。");
        }
        return store.query(watchId);
    }
}
