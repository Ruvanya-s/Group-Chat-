
package chat.client;

import java.util.Scanner;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import chat.grpc.ChatMessage;
import chat.grpc.ChatServiceGrpc;
import chat.grpc.GetChatHistoryRequest;
import chat.grpc.GetChatHistoryResponse;
import chat.grpc.SendMessageRequest;
import chat.grpc.SendMessageResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

public class ChatClient {

    public static void main(String[] args) {

        try (Scanner scanner = new Scanner(System.in)) {

            // Display available server nodes.
            System.out.println("===== Distributed Group Chat =====");

            for (int i = 1; i <= 5; i++) {
                System.out.println("Node " + i + " - Port " + (50050 + i));
            }

            // Select a server node.
            System.out.print("Select a node (1-5): ");
            String input = scanner.nextLine();

            int nodeId;

            try {
                nodeId = Integer.parseInt(input);
            } catch (NumberFormatException e) {
                System.out.println("Please enter a valid number.");
                return;
            }

            // Validate the selected node.
            if (nodeId < 1 || nodeId > 5) {
                System.out.println("Invalid node ID.");
                return;
            }

            int port = 50050 + nodeId;

            // Get username.
            System.out.print("Enter your username: ");
            String username = scanner.nextLine().trim();

            if (username.isEmpty()) {
                System.out.println("Username cannot be empty.");
                return;
            }

            // Establish connection to the selected server.
            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress("localhost", port)
                    .usePlaintext()
                    .build();

            try {

                // Create a blocking stub.
                ChatServiceGrpc.ChatServiceBlockingStub stub =
                        ChatServiceGrpc.newBlockingStub(channel);

                System.out.println("\nConnected to Node " + nodeId);
                System.out.println("Welcome, " + username + "!");

                boolean running = true;

                // Main chat menu.
                while (running) {

                    System.out.println("\n===== Chat Menu =====");
                    System.out.println("1. Send Message");
                    System.out.println("2. View Chat History");
                    System.out.println("3. Exit");
                    System.out.print("Select an option: ");

                    String choice = scanner.nextLine();

                    switch (choice) {

                        case "1":
                            sendMessage(stub, scanner, username);
                            break;

                        case "2":
                            viewChatHistory(stub);
                            break;

                        case "3":
                            running = false;
                            System.out.println("Leaving the chat. Goodbye!");
                            break;

                        default:
                            System.out.println("Invalid option. Try again.");
                    }
                }

            } catch (StatusRuntimeException e) {

                System.out.println("Communication with Node "
                        + nodeId + " failed.");

                System.out.println("Error: " + e.getStatus());

            } finally {

                // Gracefully shut down the channel.
                channel.shutdown();

                try {
                    if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                        channel.shutdownNow();
                    }
                } catch (InterruptedException e) {
                    channel.shutdownNow();
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    // Send a chat message to the server.
    private static void sendMessage(
            ChatServiceGrpc.ChatServiceBlockingStub stub,
            Scanner scanner,
            String username) {

        System.out.print("Enter your message: ");
        String content = scanner.nextLine().trim();

        if (content.isEmpty()) {
            System.out.println("Message cannot be empty.");
            return;
        }

        // Construct the chat message.
        ChatMessage message = ChatMessage.newBuilder()
                .setMessageId(UUID.randomUUID().toString())
                .setSender(username)
                .setContent(content)
                .build();

        // Construct the request.
        SendMessageRequest request = SendMessageRequest.newBuilder()
                .setMessage(message)
                .build();

        try {

            // Send the message to the server.
            SendMessageResponse response = stub
                    .withDeadlineAfter(5, TimeUnit.SECONDS)
                    .sendMessage(request);

            if (response.getSuccess()) {
                System.out.println("Message sent successfully!");
            } else {
                System.out.println(
                        "Message failed: " + response.getStatus());
            }

        } catch (StatusRuntimeException e) {
            System.out.println(
                    "Unable to send message: " + e.getStatus());
        }
    }

    // Retrieve and display chat history.
    private static void viewChatHistory(
            ChatServiceGrpc.ChatServiceBlockingStub stub) {

        GetChatHistoryRequest request =
                GetChatHistoryRequest.newBuilder().build();

        try {

            // Request chat history from the server.
            GetChatHistoryResponse response = stub
                    .withDeadlineAfter(5, TimeUnit.SECONDS)
                    .getChatHistory(request);

            System.out.println("\n===== Chat History =====");

            if (response.getMessagesCount() == 0) {
                System.out.println("No messages available.");
                return;
            }

            // Display all retrieved messages.
            for (ChatMessage message : response.getMessagesList()) {
                System.out.println(
                        "[L = " + message.getLogicalTimestamp() + "] "
                        + message.getSender() + ": "
                        + message.getContent());
            }

        } catch (StatusRuntimeException e) {
            System.out.println(
                    "Unable to retrieve chat history: " + e.getStatus());
        }
    }
}
