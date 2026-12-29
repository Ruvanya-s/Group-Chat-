// Main objective: Listening to the incoming client requests but does not process the chat messages.
package chat.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import chat.config.NodeConfig;

import chat.replication.ReplicaClient;
import chat.replication.ReplicationManager;
import chat.replication.ReplicatedLog;
import chat.replication.ReplicationServiceImpl;

import java.util.Map;
import java.util.LinkedHashMap;

public class ChatServer {

    public static void main(String[] args) throws Exception {
    	//node ID , default is 1 
        int nodeId = args.length > 0 ? Integer.parseInt(args[0]) : 1;
        
        // port number , default is 50051
        int port = args.length > 1? Integer.parseInt(args[1]) : NodeConfig.getPort(nodeId);
        
        // Create a local replicated log for this server.
        ReplicatedLog log = new ReplicatedLog();

        ReplicationManager manager = null;

        // Only Node 1 temporarily acts as the leader.
        if (nodeId == 1) 
        {

            Map<Integer, ReplicaClient> followers =
                    new LinkedHashMap<>();

            for (NodeConfig.NodeInfo node : NodeConfig.getAllNodes()) {

                if (node.nodeId() != nodeId) 
                {

                    followers.put(node.nodeId(),new ReplicaClient(node.nodeId()));
                }
            }

            manager = new ReplicationManager(log, followers);
        }

        ChatServiceImpl chatService = new ChatServiceImpl(nodeId, log, manager);
        // Create and start gRPC server 
        // specifies which port the server should listen to 
        Server server = ServerBuilder.forPort(port)
                .addService(chatService)
                //gRPC receives AppendEntries request
                .addService(new ReplicationServiceImpl(log))
                //Creates the actual server object using all the configurations 
                .build() 
                //Start listening for incoming requests
                .start();
        
        System.out.println("Node " + nodeId + " started.");
        System.out.println("Listening on port " + port);
        System.out.println("Chat service registered.");
        System.out.println("Replication service registered.");

        //close all followers in the gRPC
        ReplicationManager leaderManager = manager;

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {

            server.shutdownNow();

            chatService.close();

            if (leaderManager != null) {

                leaderManager.close();
            }
        }));

        // Keep the server running to receive client requests 
        server.awaitTermination();
    }
}
