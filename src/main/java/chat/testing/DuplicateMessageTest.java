//Only for testing purposes 
// To test the messages with duplicated IDs

package chat.testing;

import chat.grpc.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.UUID;

public class DuplicateMessageTest {

    public static void main(String[] args) {

        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 50052)
                .usePlaintext()
                .build();

        try {
            ChatServiceGrpc.ChatServiceBlockingStub stub =
                    ChatServiceGrpc.newBlockingStub(channel);

            // Generate one unique ID for this test.
            String messageId = UUID.randomUUID().toString();

            ChatMessage message = ChatMessage.newBuilder()
                    .setMessageId(messageId)
                    .setSender("TestUser")
                    .setContent("Duplicate ID Test")
                    .build();

            SendMessageRequest request =
                    SendMessageRequest.newBuilder()
                            .setMessage(message)
                            .build();

            // First attempt
            SendMessageResponse response1 =
                    stub.sendMessage(request);

            System.out.println("First attempt:");
            System.out.println("Success: " + response1.getSuccess());
            System.out.println(response1.getStatus());

            // Second attempt using the exact same request
            SendMessageResponse response2 =
                    stub.sendMessage(request);

            System.out.println("\nSecond attempt:");
            System.out.println("Success: " + response2.getSuccess());
            System.out.println(response2.getStatus());

            // Retrieve chat history
            GetChatHistoryResponse history =
                    stub.getChatHistory(
                            GetChatHistoryRequest.newBuilder().build()
                    );

            long count = history.getMessagesList()
                    .stream()
                    .filter(m -> m.getMessageId().equals(messageId))
                    .count();

            System.out.println("\nStored copies: " + count);

            if (response1.getSuccess()
                    && !response2.getSuccess()
                    && count == 1) {

                System.out.println("TEST PASSED");

            } else {
                System.out.println("TEST FAILED");
            }

        } finally {
            channel.shutdownNow();
        }
    }
}