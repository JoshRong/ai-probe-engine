package com.example.aiprobeengine;

import com.google.protobuf.Empty;
import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import org.apache.skywalking.apm.network.common.v3.Commands;

/** 只确认 Agent 的附加上报，不存储指标和事件，也不下发配置变更。 */
final class AgentCompatibility {
    private AgentCompatibility() {}

    static ServerServiceDefinition unary(String service, String method) {
        String name = "skywalking.v3." + service;
        return ServerServiceDefinition.builder(name)
                .addMethod(descriptor(name, method, MethodDescriptor.MethodType.UNARY),
                        ServerCalls.asyncUnaryCall((request, response) -> GrpcReceiver.acknowledge(response)))
                .build();
    }

    static ServerServiceDefinition streaming(String service, String... methods) {
        String name = "skywalking.v3." + service;
        var builder = ServerServiceDefinition.builder(name);
        for (String method : methods) {
            builder.addMethod(descriptor(name, method, MethodDescriptor.MethodType.CLIENT_STREAMING),
                    ServerCalls.asyncClientStreamingCall(AgentCompatibility::consume));
        }
        return builder.build();
    }

    private static MethodDescriptor<Empty, Commands> descriptor(
            String service, String method, MethodDescriptor.MethodType type) {
        // Empty 将不同版本的请求字段视为未知字段，仍由 protobuf 校验消息格式。
        return MethodDescriptor.<Empty, Commands>newBuilder()
                .setType(type)
                .setFullMethodName(MethodDescriptor.generateFullMethodName(service, method))
                .setRequestMarshaller(ProtoUtils.marshaller(Empty.getDefaultInstance()))
                .setResponseMarshaller(ProtoUtils.marshaller(Commands.getDefaultInstance()))
                .build();
    }

    private static StreamObserver<Empty> consume(StreamObserver<Commands> response) {
        return new StreamObserver<>() {
            @Override
            public void onNext(Empty ignored) {
                // 逐条丢弃，不在流中累积数据。
            }

            @Override
            public void onError(Throwable error) {
                // 客户端已取消或传输失败，不能再发送成功响应。
            }

            @Override
            public void onCompleted() {
                GrpcReceiver.acknowledge(response);
            }
        };
    }
}
