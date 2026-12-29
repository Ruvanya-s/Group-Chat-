package chat.testing;

import chat.grpc.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.util.Scanner;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public class UncommittedRetryTest
{
    public static void main(String[] args)
    {
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 50051)
                .usePlaintext()
                .build();

        Scanner scanner = new Scanner(System.in);

        try
        {
            ChatServiceGrpc.ChatServiceBlockingStub stub =
                    ChatServiceGrpc.newBlockingStub(channel);

            String messageId = UUID.randomUUID().toString();

            ChatMessage message = ChatMessage.newBuilder()
                    .setMessageId(messageId)
                    .setSender("TestUser")
                    .setContent("Uncommitted Retry Test")
                    .build();

            SendMessageRequest request =
                    SendMessageRequest.newBuilder()
                            .setMessage(message)
                            .build();

            // First attempt with insufficient replicas.
            SendMessageResponse response1 = stub
                    .withDeadlineAfter(45, TimeUnit.SECONDS)
                    .sendMessage(request);

            System.out.println("First attempt:");
            System.out.println("Success: " + response1.getSuccess());
            System.out.println(response1.getStatus());

            // Check that the uncommitted message is not visible.
            long beforeRetry = stub.getChatHistory(
                    GetChatHistoryRequest.newBuilder().build())
                    .getMessagesList()
                    .stream()
                    .filter(m -> m.getMessageId().equals(messageId))
                    .count();

            System.out.println("Committed copies: " + beforeRetry);

            // Wait for another follower to start.
            System.out.println("\nStart Node 3 and press Enter.");
            scanner.nextLine();

            // Retry using exactly the same message ID and content.
            SendMessageResponse response2 = stub
                    .withDeadlineAfter(45, TimeUnit.SECONDS)
                    .sendMessage(request);

            System.out.println("Second attempt:");
            System.out.println("Success: " + response2.getSuccess());
            System.out.println(response2.getStatus());

            long afterRetry = stub.getChatHistory(
                    GetChatHistoryRequest.newBuilder().build())
                    .getMessagesList()
                    .stream()
                    .filter(m -> m.getMessageId().equals(messageId))
                    .count();

            System.out.println("Committed copies: " + afterRetry);

            if (!response1.getSuccess()
                    && beforeRetry == 0
                    && response2.getSuccess()
                    && afterRetry == 1)
            {
                System.out.println("TEST PASSED");
            }
            else
            {
                System.out.println("TEST FAILED");
            }

        }
        finally
        {
            channel.shutdownNow();
            scanner.close();
        }
    }
}
