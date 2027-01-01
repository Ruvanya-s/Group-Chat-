
package chat.server;

import chat.faulttolerance.FailureDetector;
import chat.faulttolerance.HeartbeatManager;

import io.grpc.Server;
import io.grpc.ServerBuilder;

public class ChatServer {

    public static void main(String[] args) throws Exception {

        int nodeId = args.length > 0
                ? Integer.parseInt(args[0]) : 1;

        int port = args.length > 1
                ? Integer.parseInt(args[1]) : 50051;

        // Start the gRPC chat server
        Server server = ServerBuilder.forPort(port)
                .addService(new ChatServiceImpl())
                .build()
                .start();

        System.out.println("Node " + nodeId + " started.");
        System.out.println("Listening on port " + port);

        // Initialize fault tolerance
        FailureDetector failureDetector = new FailureDetector();

        HeartbeatManager heartbeatManager =
                new HeartbeatManager(nodeId, failureDetector);

        heartbeatManager.start();

        // Gracefully stop heartbeat monitoring when server shuts down
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Stopping Node " + nodeId);

            heartbeatManager.stop();
            server.shutdown();
        }));

        server.awaitTermination();
    }
}
