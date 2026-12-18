/* Main Objective - server to server communition for replication using gRPC  */

package chat.replication;

import chat.config.NodeConfig;
import chat.grpc.replication.AppendEntriesRequest;
import chat.grpc.replication.AppendEntriesResponse;
import chat.grpc.replication.ReplicationServiceGrpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.util.concurrent.TimeUnit;

public class ReplicaClient {

    private final ManagedChannel channel;

    private final ReplicationServiceGrpc.ReplicationServiceBlockingStub stub;

    // Connect using the node ID.
    public ReplicaClient(int nodeId) 
    {

        this(NodeConfig.getHost(nodeId), NodeConfig.getPort(nodeId));
    }

    // Connect using the host and port.
    public ReplicaClient(String host, int port) 
    {

        channel = ManagedChannelBuilder
                .forAddress(host, port)
                .usePlaintext()
                .build();

        stub = ReplicationServiceGrpc.newBlockingStub(channel); //to use the channel 
    }

    // Send an AppendEntries request to another node.
    public AppendEntriesResponse appendEntries(AppendEntriesRequest request) 
    {

        return stub
                .withDeadlineAfter(3, TimeUnit.SECONDS)
                .appendEntries(request); // remote method call
    }

    //close the gRPC connection.
    //To release the resources used for communication between servers when the connection is no longer needed.
    public void close() 
    {

        channel.shutdownNow();
    }
}