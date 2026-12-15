
package chat.client;

import chat.grpc.ChatServiceGrpc;
import chat.grpc.PingRequest;
import chat.grpc.PingResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

import java.util.Scanner;
import java.util.concurrent.TimeUnit;

public class ChatClient {

    public static void main(String[] args) throws InterruptedException {

        // Automatically close the scanner when leaving the try block.
        try (Scanner scanner = new Scanner(System.in)) {

            // Display available server nodes.
            System.out.println("===== Distributed Group Chat =====");

            for (int i = 1; i <= 5; i++) {
                System.out.println("Node " + i + " - Port " + (50050 + i));
            }

            // Read the selected node ID.
            System.out.print("Select a node (1-5): ");

            if (!scanner.hasNextInt()) {
                System.out.println("Please enter a valid number.");
                return;
            }

            int nodeId = scanner.nextInt();

            // Validate the node ID.
            if (nodeId < 1 || nodeId > 5) {
                System.out.println("Invalid node ID.");
                return;
            }

            // Consume the remaining newline.
            scanner.nextLine();

            // Calculate the corresponding port.
            int port = 50050 + nodeId;

            // Read the message.
            System.out.print("Enter your message: ");
            String message = scanner.nextLine();

            // Establish the communication channel.
            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress("localhost", port)
                    .usePlaintext()
                    .build();

            try {

                // Create a blocking stub.
                ChatServiceGrpc.ChatServiceBlockingStub stub =
                        ChatServiceGrpc.newBlockingStub(channel);

                // Construct the request.
                PingRequest request = PingRequest.newBuilder()
                        .setMessage(message)
                        .build();

                System.out.println("Sending to Node " + nodeId);

                // Send the request with a deadline of 5 seconds.
                PingResponse response = stub
                        .withDeadlineAfter(5, TimeUnit.SECONDS)
                        .ping(request);

                // Display the response.
                System.out.println(response.getMessage());

            } catch (StatusRuntimeException e) {

                // Handle communication failures.
                System.out.println("Communication with Node "
                        + nodeId + " failed.");

                System.out.println("Error: " + e.getStatus());

            } finally {

                // Gracefully shut down the channel.
                channel.shutdown();

                try {
                    // Force shutdown if the channel does not terminate.
                    if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                        channel.shutdownNow();
                    }
                } catch (InterruptedException e) {
                    channel.shutdownNow();
                    throw e;
                }
            }
        }
    }
}
