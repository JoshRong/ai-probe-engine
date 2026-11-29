package com.example.aiprobeengine;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import java.util.List;
import java.util.StringJoiner;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping(path = "/api/traces", produces = MediaType.APPLICATION_JSON_VALUE)
class TraceController {
    private static final JsonFormat.Printer JSON = JsonFormat.printer().omittingInsignificantWhitespace();
    private final TraceStore store;

    TraceController(TraceStore store) {
        this.store = store;
    }

    @GetMapping
    List<String> traceIds() {
        return store.traceIds();
    }

    @GetMapping("/{traceId}")
    String trace(@PathVariable String traceId) throws InvalidProtocolBufferException {
        var segments = store.find(traceId);
        if (segments.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
        var json = new StringJoiner(",", "[", "]");
        for (var segment : segments) {
            json.add(JSON.print(segment));
        }
        return json.toString();
    }
}
