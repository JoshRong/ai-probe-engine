package com.example.aiprobeengine;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.skywalking.apm.network.common.v3.Commands;
import org.apache.skywalking.apm.network.language.agent.v3.SegmentObject;
import org.apache.skywalking.apm.network.language.agent.v3.SpanObject;
import org.apache.skywalking.apm.network.language.agent.v3.TraceSegmentReportServiceGrpc;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "probe.grpc.port=0")
class AiProbeEngineApplicationTests {
    @Autowired
    private GrpcReceiver.Listener listener;

    @LocalServerPort
    private int httpPort;

    @Test
    void receivesStreamingTraceAndReturnsItsSpansOverHttp() throws Exception {
        var channel = ManagedChannelBuilder.forAddress("127.0.0.1", listener.server().getPort())
                .usePlaintext().build();
        try {
            var completed = new CompletableFuture<Commands>();
            var request = TraceSegmentReportServiceGrpc.newStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS)
                    .collect(new StreamObserver<>() {
                        private Commands commands;

                        @Override
                        public void onNext(Commands value) {
                            commands = value;
                        }

                        @Override
                        public void onError(Throwable error) {
                            completed.completeExceptionally(error);
                        }

                        @Override
                        public void onCompleted() {
                            completed.complete(commands);
                        }
                    });
            request.onNext(SegmentObject.newBuilder().setTraceId("example-trace")
                    .setTraceSegmentId("example-segment").setService("example-service")
                    .addSpans(SpanObject.newBuilder().setOperationName("GET:/example").setIsError(true))
                    .build());
            request.onCompleted();
            assertThat(completed.get(5, TimeUnit.SECONDS)).isEqualTo(Commands.getDefaultInstance());

            var client = HttpClient.newHttpClient();
            var homepage = get(client, "/");
            assertThat(homepage.statusCode()).isEqualTo(200);
            assertThat(homepage.body()).contains("<html lang=\"zh-CN\">", "id=\"trace-list\"", "id=\"detail\"");

            var response = get(client, "/api/traces/example-trace");
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).contains("example-segment", "GET:/example", "\"isError\":true");
            assertThat(get(client, "/api/traces").body()).isEqualTo("[\"example-trace\"]");
            assertThat(get(client, "/api/traces/missing").statusCode()).isEqualTo(404);
        } finally {
            channel.shutdownNow();
        }
    }

    private HttpResponse<String> get(HttpClient client, String path) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + httpPort + path)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
