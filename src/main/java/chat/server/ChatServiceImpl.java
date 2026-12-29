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
import io.grpc.stub.StreamObserver;
import io.grpc.StatusRuntimeException;
import chat.grpc.replication.LogEntry;

public class ChatServiceImpl extends ChatServiceGrpc.ChatServiceImplBase {

    private final int nodeId;
    private final ReplicatedLog log;
    private final ReplicationManager replicationManager;
    private final LeaderClient leaderClient;

    private static final int LEADER_ID = 1;

    //Both ChatServiceImp and ReplicationManager must use the same local replicated log as ReplicationServiceImpl
    public ChatServiceImpl(int nodeId,ReplicatedLog log,ReplicationManager replicationManager) 
    {

        this.nodeId = nodeId;
        this.log = log;
        this.replicationManager = replicationManager;
        this.leaderClient = nodeId != LEADER_ID ? new LeaderClient(LEADER_ID) : null; //only follower nodes 
    }

    // Test during failure and recovery
    @Override
    public void ping(PingRequest request, StreamObserver<PingResponse> responseObserver) {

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

        // Forward follower requests to the leader.
        if (nodeId != LEADER_ID) 
        {

            try {

                System.out.println("Forwarding message to leader Node " + LEADER_ID);

                SendMessageResponse response = leaderClient.sendMessage(request);

                responseObserver.onNext(response);
                responseObserver.onCompleted();

            } 
            catch (StatusRuntimeException e) 
            {

                responseObserver.onError(e);
            }

            return;
        }

        //Prevent message loss and duplication when a message is submitted again after an unsuccessful or interrupted request
        // Search for an existing entry with the same message ID.
        LogEntry existingEntry = log.getEntries().stream().filter(entry -> entry.getMessage().getMessageId().equals(message.getMessageId())).findFirst().orElse(null);

        if (existingEntry != null)
        {
            // Reject the same ID being used for a different message.
            if (!existingEntry.getMessage().equals(message))
            {
                responseObserver.onNext(SendMessageResponse.newBuilder()
                        .setSuccess(false)
                        .setStatus("Conflicting message ID.")
                        .build());

                responseObserver.onCompleted();
                return;
            }

            // Check whether the existing message is already committed.
            // Distinguish committed and uncommitted entries.
            if (existingEntry.getIndex() <= log.getCommitIndex())
            {
                responseObserver.onNext(SendMessageResponse.newBuilder()
                        .setSuccess(true)
                        .setStatus("Message already committed.")
                        .build());

                responseObserver.onCompleted();
                return;
            }

            // Retry replication of the existing uncommitted entry.
            boolean committed = replicationManager.retryUncommitted(existingEntry.getIndex());

            String status;

            if (committed)
            {
                status = "Existing message committed successfully.";
            }
            else
            {
                status = "Message remains uncommitted. Retry later.";
            }

            responseObserver.onNext(SendMessageResponse.newBuilder()
                            .setSuccess(committed)
                            .setStatus(status)
                            .build());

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
        // Forward follower read requests to the leader.
        if (nodeId != LEADER_ID) 
        {

            try {

                System.out.println("Forwarding history request to leader Node " + LEADER_ID);

                GetChatHistoryResponse response =leaderClient.getChatHistory(request);

                responseObserver.onNext(response);
                responseObserver.onCompleted();

            } catch (StatusRuntimeException e) 
            {

                responseObserver.onError(e);
            }

            return;
        }

        // Retrieve the stored messages and build the response.
        GetChatHistoryResponse response =GetChatHistoryResponse.newBuilder().addAllMessages(log.getCommittedMessages()).build();

        // Send the chat history to the client.
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    public void close() 
    {

        if (leaderClient != null) 
        {

            leaderClient.close();
        }
    }


}
