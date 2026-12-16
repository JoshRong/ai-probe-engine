package com.example.aiprobeengine;

import io.grpc.Attributes;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerTransportFilter;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import org.apache.skywalking.apm.network.common.v3.Commands;
import org.apache.skywalking.apm.network.management.v3.InstancePingPkg;
import org.apache.skywalking.apm.network.management.v3.InstanceProperties;
import org.apache.skywalking.apm.network.management.v3.ManagementServiceGrpc;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class GrpcReceiver {
    private static final Logger LOGGER = LoggerFactory.getLogger(GrpcReceiver.class);
    private static final Attributes.Key<ProbeStatusRegistry.Connection> PROBE_CONNECTION =
            Attributes.Key.create("probe-connection");
    private static final Context.Key<ProbeStatusRegistry.Connection> CURRENT_CONNECTION =
            Context.key("probe-connection");

    static ProbeStatusRegistry.Connection currentConnection() {
        return CURRENT_CONNECTION.get();
    }

    @Bean(destroyMethod = "close")
    Listener traceListener(TraceReceiver receiver, WatchRulesReceiver watchRules, WatchLogReceiver watchLogs,
                           ProbeStatusRegistry probes,
                           @Value("${probe.grpc.host}") String host,
                           @Value("${probe.grpc.port}") int port) throws IOException {
        var management = new ManagementServiceGrpc.ManagementServiceImplBase() {
            @Override
            public void reportInstanceProperties(InstanceProperties request, StreamObserver<Commands> response) {
                probes.observe(currentConnection(), request.getService(), request.getServiceInstance());
                acknowledge(response);
            }

            @Override
            public void keepAlive(InstancePingPkg request, StreamObserver<Commands> response) {
                probes.observe(currentConnection(), request.getService(), request.getServiceInstance());
                acknowledge(response);
            }
        };
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress(host, port))
                .addTransportFilter(new ServerTransportFilter() {
                    // 按实际连接跟踪实例，避免将同一 IP 下的多个探针当成一个实例。
                    @Override
                    public Attributes transportReady(Attributes attributes) {
                        LOGGER.info("SkyWalking gRPC connection established: remote={}",
                                attributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR));
                        return attributes.toBuilder().set(PROBE_CONNECTION, probes.new Connection()).build();
                    }

                    @Override
                    public void transportTerminated(Attributes attributes) {
                        var connection = attributes.get(PROBE_CONNECTION);
                        if (connection != null) {
                            connection.close();
                        }
                        LOGGER.info("SkyWalking gRPC connection closed: remote={}",
                                attributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR));
                    }
                })
                .intercept(new ServerInterceptor() {
                    @Override
                    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                            ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                        var context = Context.current().withValue(CURRENT_CONNECTION,
                                call.getAttributes().get(PROBE_CONNECTION));
                        return Contexts.interceptCall(context, call, headers, next);
                    }
                })
                .addService(receiver)
                .addService(management)
                .addService(AgentCompatibility.unary("JVMMetricReportService", "collect"))
                .addService(AgentCompatibility.unary("ConfigurationDiscoveryService", "fetchConfigurations"))
                .addService(AgentCompatibility.streaming("MeterReportService", "collect", "collectBatch"))
                .addService(AgentCompatibility.streaming("EventService", "collect"))
                .addService(watchRules)
                .addService(watchLogs)
                .build()
                .start();
        LOGGER.info("SkyWalking gRPC receiver listening on {}:{}", host, server.getPort());
        return new Listener(server);
    }

    static void acknowledge(StreamObserver<Commands> response) {
        response.onNext(Commands.getDefaultInstance());
        response.onCompleted();
    }

    record Listener(Server server) implements AutoCloseable {
        @Override
        public void close() {
            server.shutdown();
            try {
                if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException interrupted) {
                server.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }
}
