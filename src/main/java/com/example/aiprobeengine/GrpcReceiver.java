package com.example.aiprobeengine;

import io.grpc.Attributes;
import io.grpc.Grpc;
import io.grpc.Server;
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

    @Bean(destroyMethod = "close")
    Listener traceListener(TraceReceiver receiver, WatchRulesReceiver watchRules, WatchLogReceiver watchLogs,
                           ProbeStatusRegistry probes,
                           @Value("${probe.grpc.host}") String host,
                           @Value("${probe.grpc.port}") int port) throws IOException {
        var management = new ManagementServiceGrpc.ManagementServiceImplBase() {
            @Override
            public void reportInstanceProperties(InstanceProperties request, StreamObserver<Commands> response) {
                probes.observe(request.getService(), request.getServiceInstance());
                acknowledge(response);
            }

            @Override
            public void keepAlive(InstancePingPkg request, StreamObserver<Commands> response) {
                probes.observe(request.getService(), request.getServiceInstance());
                acknowledge(response);
            }
        };
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress(host, port))
                .addTransportFilter(new ServerTransportFilter() {
                    // 传输连接与探针实例是不同概念。连接建立时只记录对端地址。
                    @Override
                    public Attributes transportReady(Attributes attributes) {
                        LOGGER.info("SkyWalking gRPC connection established: remote={}",
                                attributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR));
                        return attributes;
                    }

                    @Override
                    public void transportTerminated(Attributes attributes) {
                        LOGGER.info("SkyWalking gRPC connection closed: remote={}",
                                attributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR));
                    }
                })
                .addService(receiver)
                .addService(management)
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
