/*Verify that multiple clients can send messages to the same server 
    concurrently without losing or corrupting messages.
*/
package chat.testing;

import chat.grpc.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

public class ConcurrentWriteTest {

    public static void main(String[] args)
            throws InterruptedException {

        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 50052)
                .usePlaintext()
                .build();

        // Create a separate gRPC stub for each client.
        ChatServiceGrpc.ChatServiceBlockingStub stub1 =
                ChatServiceGrpc.newBlockingStub(channel);

        ChatServiceGrpc.ChatServiceBlockingStub stub2 =
                ChatServiceGrpc.newBlockingStub(channel);

        // Identify messages belonging to this test.
        String testId = UUID.randomUUID().toString();

        AtomicInteger successfulWrites = new AtomicInteger(0);

        // Allow both threads to start sending together.
        CountDownLatch startSignal = new CountDownLatch(1);

        Thread clientA = new Thread(() ->
                sendMessages(stub1, "ClientA", testId,
                        successfulWrites, startSignal));

        Thread clientB = new Thread(() ->
                sendMessages(stub2, "ClientB", testId,
                        successfulWrites, startSignal));

        try {
            System.out.println("Starting concurrent write test...");

            clientA.start();
            clientB.start();

            // Release both clients.
            startSignal.countDown();

            // Wait until both clients finish.
            clientA.join();
            clientB.join();

            // Retrieve chat history.
            GetChatHistoryResponse history =
                    stub1.getChatHistory(
                            GetChatHistoryRequest.newBuilder()
                                    .build());

            long storedMessages = history.getMessagesList()
                    .stream()
                    .filter(m -> m.getMessageId().startsWith(testId))
                    .count();

            long uniqueMessages = history.getMessagesList()
                    .stream()
                    .map(ChatMessage::getMessageId)
                    .filter(id -> id.startsWith(testId))
                    .distinct()
                    .count();

            System.out.println("\n===== TEST RESULTS =====");

            System.out.println("Expected messages: 20");

            System.out.println("Successful writes: "
                    + successfulWrites.get());

            System.out.println("Stored messages: "
                    + storedMessages);

            System.out.println("Unique messages: "
                    + uniqueMessages);

            if (successfulWrites.get() == 20
                    && storedMessages == 20
                    && uniqueMessages == 20) {

                System.out.println("TEST PASSED");

            } else {
                System.out.println("TEST FAILED");
            }

        } finally {
            channel.shutdownNow();
        }
    }

    private static void sendMessages(
            ChatServiceGrpc.ChatServiceBlockingStub stub,
            String sender,
            String testId,
            AtomicInteger successfulWrites,
            CountDownLatch startSignal) {

        try {
            startSignal.await();

            for (int i = 1; i <= 10; i++) {

                ChatMessage message = ChatMessage.newBuilder()
                        .setMessageId(testId + "-" + sender + "-" + i)
                        .setSender(sender)
                        .setContent("Message " + i)
                        .build();

                SendMessageResponse response =
                        stub.sendMessage(
                                SendMessageRequest.newBuilder()
                                        .setMessage(message)
                                        .build());

                if (response.getSuccess()) {
                    successfulWrites.incrementAndGet();
                }

                System.out.println(sender + " sent message "
                        + i + ": " + response.getSuccess());
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}