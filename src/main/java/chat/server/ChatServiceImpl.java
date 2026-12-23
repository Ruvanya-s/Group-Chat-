//Main Objective: handle client requests , store and retrieve chats , replication mechanism instead of being stored independently
package chat.server;

import chat.grpc.ChatServiceGrpc;
import chat.grpc.PingRequest;
import chat.grpc.PingResponse;
import chat.grpc.ChatMessage;
import chat.grpc.SendMessageRequest;
import chat.grpc.SendMessageResponse;
import chat.grpc.GetChatHistoryRequest;
import chat.grpc.GetChatHistoryResponse;

import chat.replication.ReplicatedLog;
import chat.replication.ReplicationManager;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

public class ChatServiceImpl extends ChatServiceGrpc.ChatServiceImplBase {

    private final int nodeId;
    private final ReplicatedLog log;
    private final ReplicationManager replicationManager;

    private static final int LEADER_ID = 1;

    //Both ChatServiceImp and ReplicationManager must use the same local replicated log as ReplicationServiceImpl
    public ChatServiceImpl(int nodeId,ReplicatedLog log,ReplicationManager replicationManager) 
    {

        this.nodeId = nodeId;
        this.log = log;
        this.replicationManager = replicationManager;
    }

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
    public  synchronized void sendMessage(SendMessageRequest request, StreamObserver<SendMessageResponse> responseObserver) {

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

        // Only the temporary leader coordinates writes.
        if (nodeId != LEADER_ID) {

            SendMessageResponse response = SendMessageResponse.newBuilder()
                            .setSuccess(false)
                            .setStatus("Please connect to leader.")
                            .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
            return;
        }

        // Preserve basic duplicate message ID prevention.
        boolean duplicate = log.getEntries().stream().anyMatch(entry -> entry.getMessage().getMessageId().equals(message.getMessageId()));

        if (duplicate) {

            SendMessageResponse response = SendMessageResponse.newBuilder()
                            .setSuccess(false)
                            .setStatus("Message ID already exists.")
                            .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
            return;
        }

        // Replicate the message and attempt commitment.
        //The client only receives a successful message submission response after the majority commitment mechanism succeeds
        boolean committed = replicationManager.replicateAndCommit(message);

        // Create a status message based on the result.
        String status;

        if (committed) 
        {

            status = "Message replcaited and committed successfully.";

        } else {

            status = "Message not committed yet.";
        }

        // Build the response.
        SendMessageResponse response =SendMessageResponse.newBuilder()
                        .setSuccess(committed)
                        .setStatus(status)
                        .build();

        // Send the response to the client.
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

     // Retrieve only committed messages from the leader.

    @Override
    public void getChatHistory(GetChatHistoryRequest request,StreamObserver<GetChatHistoryResponse> responseObserver) 
    {
        // Temporarily serve reads only from the fixed leader.
        if (nodeId != LEADER_ID) 
        {

            responseObserver.onError(
                    Status.FAILED_PRECONDITION
                            .withDescription(
                                    "Please retrieve history from Leader.")
                            .asRuntimeException());

            return;
        }

        // Retrieve the stored messages and build the response.
        GetChatHistoryResponse response =GetChatHistoryResponse.newBuilder().addAllMessages(log.getCommittedMessages()).build();

        // Send the chat history to the client.
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
