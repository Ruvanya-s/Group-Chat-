//Main Objective: handle client requests , store and retrieve chats
package chat.server;

import chat.grpc.ChatServiceGrpc;
import chat.grpc.PingRequest;
import chat.grpc.PingResponse;
import chat.grpc.ChatMessage;
import chat.grpc.SendMessageRequest;
import chat.grpc.SendMessageResponse;
import chat.grpc.GetChatHistoryRequest;
import chat.grpc.GetChatHistoryResponse;

import chat.model.MessageStore;
import chat.ordering.LamportClock;
import chat.ordering.PhysicalClock;
import java.time.Instant;
import io.grpc.stub.StreamObserver;

public class ChatServiceImpl
        extends ChatServiceGrpc.ChatServiceImplBase {

    // Create a message store for this server.
    private final MessageStore messageStore = new MessageStore();

    // Create a logical clock for this server.
    private final LamportClock logicalClock = new LamportClock();

    // Create a physical clock for this server with simulated offset
    private final PhysicalClock physicalClock = new PhysicalClock(Long.getLong("chat.clockOffsetMs", 0L));

    // Test during failure and recovery
    @Override
    public void ping(PingRequest request,
                     StreamObserver<PingResponse> responseObserver) {

        String message = request.getMessage();

        System.out.println("Received from client: " + message);

        PingResponse response = PingResponse.newBuilder()
                .setMessage("Server received: " + message)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    // Receiving and storing
    @Override
    public void sendMessage(SendMessageRequest request, StreamObserver<SendMessageResponse> responseObserver) {

        // Extract the chat message from the request.
        ChatMessage message = request.getMessage();

        // Validate the message fields.
        if (message.getMessageId().isBlank()|| message.getSender().isBlank()|| message.getContent().isBlank()) 
        {

            SendMessageResponse response =SendMessageResponse.newBuilder()
                            .setSuccess(false)
                            .setStatus("Invalid message.")
                            .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
            return;
        }

        // Attempt to store the message.
        boolean added;
        long physicalTimestamp;

        synchronized (messageStore) {
            physicalTimestamp = physicalClock.nowMillis();

            message = message.toBuilder()
                    .setLogicalTimestamp(logicalClock.tick())
                    .build();

            added = messageStore.addMessage(message);
        }

        // Create a status message based on the result.
        String status;

        if (added) 
        {

            status = "Message stored successfully.";

            System.out.println("Message ID: " + message.getMessageId());

            System.out.println(message.getSender() + ": " + message.getContent());

            System.out.println("Physical Time: " + Instant.ofEpochMilli(physicalTimestamp));

            System.out.println("Logical Timestamp: " + message.getLogicalTimestamp());

            System.out.println("Clock offset (ms): " + physicalClock.getOffsetMillis());

            System.out.println("Total messages: " + messageStore.size());

        } else {

            status = "Message ID already exists.";

            System.out.println("Repeated message ID: " + message.getMessageId());
        }

        // Build the response.
        SendMessageResponse response =SendMessageResponse.newBuilder()
                        .setSuccess(added)
                        .setStatus(status)
                        .build();

        // Send the response to the client.
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

     //Retrieve all messages stored on this server.

    @Override
    public void getChatHistory(
            GetChatHistoryRequest request,
            StreamObserver<GetChatHistoryResponse> responseObserver) {

        // Retrieve the stored messages and build the response.
        GetChatHistoryResponse response =GetChatHistoryResponse.newBuilder()
                        .addAllMessages(messageStore.getMessages())
                        .build();

        System.out.println("Chat history requested.");

        System.out.println("Returning "+ response.getMessagesCount() + " messages.");

        // Send the chat history to the client.
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
