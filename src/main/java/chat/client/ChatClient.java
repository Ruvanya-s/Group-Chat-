
package chat.client;

import chat.grpc.ChatServiceGrpc;
import chat.grpc.PingRequest;
import chat.grpc.PingResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.concurrent.TimeUnit;

public class ChatClient {

    public static void main(String[] args) {

        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 50051)
                .usePlaintext()
                .build();

        try {

            ChatServiceGrpc.ChatServiceBlockingStub stub =
                    ChatServiceGrpc.newBlockingStub(channel);

            PingRequest request = PingRequest.newBuilder()
                    .setMessage("Hello from Ruvanya")
                    .build();

            PingResponse response = stub
                    .withDeadlineAfter(5, TimeUnit.SECONDS)
                    .ping(request);

            System.out.println(response.getMessage());

        } finally {
            channel.shutdownNow();
        }
    }
}

