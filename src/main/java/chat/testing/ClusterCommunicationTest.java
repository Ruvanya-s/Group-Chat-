/*Verify that all five server nodes are capable of receiving and processing gRPC requests. */
package chat.testing;

import chat.grpc.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public class ClusterCommunicationTest {

    public static void main(String[] args) {

        int passedNodes = 0;

        // Test all five server nodes.
        for (int nodeId = 1; nodeId <= 5; nodeId++) {

            int port = 50050 + nodeId;

            System.out.println("\n===== Testing Node "
                    + nodeId + " =====");

            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress("localhost", port)
                    .usePlaintext()
                    .build();

            try {

                ChatServiceGrpc.ChatServiceBlockingStub stub =
                        ChatServiceGrpc.newBlockingStub(channel);

                // 1. Test Ping RPC.
                PingResponse ping = stub
                        .withDeadlineAfter(3, TimeUnit.SECONDS)
                        .ping(PingRequest.newBuilder()
                                .setMessage("Hello Node " + nodeId)
                                .build());

                boolean pingPassed = ping.getMessage().equals(
                        "Server received: Hello Node " + nodeId);

                System.out.println("Ping: " + pingPassed);

                // 2. Create a test message.
                String messageId = UUID.randomUUID().toString();

                ChatMessage message = ChatMessage.newBuilder()
                        .setMessageId(messageId)
                        .setSender("ClusterTest")
                        .setContent("Testing Node " + nodeId)
                        .build();

                // 3. Test SendMessage RPC.
                SendMessageResponse response = stub
                        .withDeadlineAfter(3, TimeUnit.SECONDS)
                        .sendMessage(SendMessageRequest.newBuilder()
                                .setMessage(message)
                                .build());

                System.out.println("Send message: "
                        + response.getSuccess());

                // 4. Test GetChatHistory RPC.
                GetChatHistoryResponse history = stub
                        .withDeadlineAfter(3, TimeUnit.SECONDS)
                        .getChatHistory(
                                GetChatHistoryRequest.newBuilder()
                                        .build());

                boolean found = history.getMessagesList()
                        .stream()
                        .anyMatch(m -> m.equals(message));

                System.out.println("Retrieve message: " + found);

                // 5. Evaluate node.
                if (pingPassed && response.getSuccess() && found) {

                    passedNodes++;
                    System.out.println("NODE PASSED");

                } else {

                    System.out.println("NODE FAILED");
                }

            } catch (Exception e) {

                System.out.println("NODE FAILED: "
                        + e.getMessage());

            } finally {

                channel.shutdownNow();
            }
        }

        // Final results.
        System.out.println("\n===== FINAL RESULTS =====");
        System.out.println("Total nodes: 5");
        System.out.println("Passed nodes: " + passedNodes);
        System.out.println("Failed nodes: " + (5 - passedNodes));

        if (passedNodes == 5) {
            System.out.println("TEST PASSED");
        } else {
            System.out.println("TEST FAILED");
        }
    }
}