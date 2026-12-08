package com.example.aiprobeengine;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

@Component
class WatchLogStore {
    private static final int CAPACITY = 2_000;
    private static final int MAX_TEXT = 8_192;
    private static final int RECENT_LIMIT = 100;
    private static final Pattern WATCH_ID = Pattern.compile(
            "[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}");
    private final ArrayDeque<Entry> entries = new ArrayDeque<>();

    static boolean isWatchId(String id) {
        return WATCH_ID.matcher(id).matches();
    }

    synchronized void add(String watchId, String ruleId, long timestamp, String service, String instance,
                          String traceId, String text) {
        // 只保留关联日志，限制条数和单条长度，避免长时间运行无限积累。
        if (entries.size() == CAPACITY) entries.removeFirst();
        entries.addLast(new Entry(watchId.toLowerCase(Locale.ROOT), timestamp, truncate(service, 256),
                truncate(instance, 256), truncate(traceId, 256), truncate(text, MAX_TEXT), truncate(ruleId, 512)));
    }

    synchronized List<Entry> query(String watchId) {
        var result = new ArrayList<Entry>();
        if (watchId == null) {
            var recent = entries.descendingIterator();
            while (recent.hasNext() && result.size() < RECENT_LIMIT) {
                result.add(recent.next());
            }
            return result;
        }
        // 按接收顺序筛选，稳定排序会保留同一毫秒内的先后顺序。
        for (var entry : entries) {
            if (entry.watchId().equalsIgnoreCase(watchId)) result.add(entry);
        }
        result.sort(Comparator.comparingLong(Entry::timestamp));
        return result;
    }

    synchronized List<Call> calls() {
        return calls(null, null);
    }

    synchronized List<Call> calls(String service, String ruleId) {
        // 扫描完整保留窗口，同一次调用只返回最后收到的一条匹配日志的元数据。
        var calls = new LinkedHashMap<String, Call>();
        var recent = entries.descendingIterator();
        while (recent.hasNext()) {
            var entry = recent.next();
            if (service != null && (!service.equals(entry.service()) || !ruleId.equals(entry.ruleId()))) continue;
            calls.computeIfAbsent(entry.watchId(), id ->
                    new Call(id, entry.timestamp(), entry.service(), entry.instance()));
        }
        return List.copyOf(calls.values());
    }

    record Call(String watchId, long timestamp, String service, String instance) {}

    private static String truncate(String value, int maxLength) {
        return value.length() <= maxLength ? value : value.substring(0, maxLength) + "…";
    }

    record Entry(String watchId, long timestamp, String service, String instance, String traceId, String text, String ruleId) {}
}
