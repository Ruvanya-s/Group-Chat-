/*Main objective: Enable followers to forward chat requests to the leader using gRPC. */

package chat.server;

import chat.config.NodeConfig;

import chat.grpc.ChatServiceGrpc;
import chat.grpc.SendMessageRequest;
import chat.grpc.SendMessageResponse;
import chat.grpc.GetChatHistoryRequest;
import chat.grpc.GetChatHistoryResponse;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.util.concurrent.TimeUnit;

public class LeaderClient 
{

    private final ManagedChannel channel;

    private final ChatServiceGrpc.ChatServiceBlockingStub stub;

    public LeaderClient(int leaderId) {

        channel = ManagedChannelBuilder
                .forAddress(NodeConfig.getHost(leaderId), NodeConfig.getPort(leaderId))
                .usePlaintext()
                .build();

        stub = ChatServiceGrpc.newBlockingStub(channel);
    }

    // Forward message to leader.
    public SendMessageResponse sendMessage(SendMessageRequest request) 
    {

        return stub.withDeadlineAfter(5, TimeUnit.SECONDS).sendMessage(request);
    }

    // Retrieve chat history from leader.
    public GetChatHistoryResponse getChatHistory(GetChatHistoryRequest request) 
    {

        return stub.withDeadlineAfter(5, TimeUnit.SECONDS).getChatHistory(request);
    }

    // Close the gRPC channel.
    public void close() 
    {

        channel.shutdownNow();
    }
}