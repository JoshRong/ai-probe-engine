package com.example.aiprobeengine;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.apache.skywalking.apm.network.common.v3.Commands;
import org.apache.skywalking.apm.network.language.agent.v3.SegmentCollection;
import org.apache.skywalking.apm.network.language.agent.v3.SegmentObject;
import org.apache.skywalking.apm.network.language.agent.v3.TraceSegmentReportServiceGrpc;
import org.springframework.stereotype.Component;

@Component
class TraceReceiver extends TraceSegmentReportServiceGrpc.TraceSegmentReportServiceImplBase {
    private final TraceStore store;
    private final ProbeStatusRegistry probes;

    TraceReceiver(TraceStore store, ProbeStatusRegistry probes) {
        this.store = store;
        this.probes = probes;
    }

    @Override
    public StreamObserver<SegmentObject> collect(StreamObserver<Commands> response) {
        return new StreamObserver<>() {
            private boolean rejected;

            @Override
            public void onNext(SegmentObject segment) {
                if (rejected) {
                    return;
                }
                if (!valid(segment)) {
                    rejected = true;
                    reject(response);
                    return;
                }
                save(segment);
            }

            @Override
            public void onError(Throwable error) {
                // Each validated segment is stored as it arrives.
            }

            @Override
            public void onCompleted() {
                if (!rejected) {
                    GrpcReceiver.acknowledge(response);
                }
            }
        };
    }

    @Override
    public void collectInSync(SegmentCollection collection, StreamObserver<Commands> response) {
        if (!collection.getSegmentsList().stream().allMatch(TraceReceiver::valid)) {
            reject(response);
            return;
        }
        collection.getSegmentsList().forEach(this::save);
        GrpcReceiver.acknowledge(response);
    }

    private void save(SegmentObject segment) {
        store.save(segment);
        probes.observe(GrpcReceiver.currentConnection(), segment.getService(), segment.getServiceInstance());
    }

    private static boolean valid(SegmentObject segment) {
        return !segment.getTraceId().isBlank() && !segment.getTraceSegmentId().isBlank();
    }

    private static void reject(StreamObserver<Commands> response) {
        response.onError(Status.INVALID_ARGUMENT
                .withDescription("traceId and traceSegmentId are required").asRuntimeException());
    }
}
