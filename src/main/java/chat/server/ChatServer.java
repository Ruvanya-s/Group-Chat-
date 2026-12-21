package chat.server;

// gRPC libraries for creating and running the server
import io.grpc.Server;
import io.grpc.ServerBuilder;

// Shared configuration containing information about all server nodes
import chat.config.NodeConfig;

// Raft consensus components
import chat.consensus.RaftNode;
import chat.consensus.ConsensusClient;
import chat.consensus.ConsensusServiceImpl;
import chat.consensus.ElectionManager;

// Java collections used to manage cluster members and peer connections
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Main entry point of a distributed group chat server.
 *
 * Responsibilities:
 * 1. Initialise the server node.
 * 2. Configure communication with other nodes.
 * 3. Initialise the Raft leader election mechanism.
 * 4. Register chat and consensus gRPC services.
 * 5. Manage the server lifecycle and resource cleanup.
 */
public class ChatServer {

    public static void main(String[] args) throws Exception {

        // ---------------------------------------------------------
        // 1. NODE CONFIGURATION
        // ---------------------------------------------------------

        // Obtain the node ID from the command-line arguments.
        // If no node ID is provided, use Node 1 by default.
        int nodeId = args.length > 0
                ? Integer.parseInt(args[0]) : 1;

        // Obtain the listening port from the command-line arguments.
        // Otherwise, retrieve the default port from NodeConfig.
        int port = args.length > 1
                ? Integer.parseInt(args[1])
                : NodeConfig.getPort(nodeId);


        // ---------------------------------------------------------
        // 2. CLUSTER MEMBERSHIP
        // ---------------------------------------------------------

        // Store the unique IDs of all nodes in the cluster.
        // A HashSet prevents duplicate node IDs.
        Set<Integer> members = new HashSet<>();

        // Retrieve all configured nodes and collect their IDs.
        for (NodeConfig.NodeInfo node : NodeConfig.getAllNodes()) {

            members.add(node.nodeId());
        }

        // Cluster membership is used by Raft to calculate
        // the number of votes required to elect a leader.
        // For a five-node cluster, the majority is three.


        // ---------------------------------------------------------
        // 3. RAFT CONSENSUS INITIALISATION
        // ---------------------------------------------------------

        // Create the Raft consensus instance for this server.
        //
        // Each node initially starts as a FOLLOWER.
        // RaftNode manages:
        // - Current election term
        // - Follower, Candidate and Leader states
        // - Voting decisions
        // - Majority vote calculation
        // - Leader identification
        // - Persistent election state

        RaftNode raftNode = new RaftNode(
                nodeId,
                members,

                // Temporary empty-log position for election testing.
                // TODO: Replace with the actual last log index
                // and last log term from the replication module.
                () -> new RaftNode.LogPosition(0, 0)
        );


        // ---------------------------------------------------------
        // 4. PEER-TO-PEER COMMUNICATION
        // ---------------------------------------------------------

        // Store gRPC clients for communicating with other servers.
        //
        // Key   : ID of the remote server
        // Value : ConsensusClient connected to that server

        Map<Integer, ConsensusClient> peers = new HashMap<>();

        // Iterate through all configured server nodes.
        for (NodeConfig.NodeInfo node : NodeConfig.getAllNodes()) {

            // A node does not need a network connection to itself,
            // because it handles its own vote locally.
            if (node.nodeId() != nodeId) {

                // Create a gRPC client using the remote node's
                // configured hostname and listening port.
                peers.put(
                        node.nodeId(),
                        new ConsensusClient(
                                node.host(),
                                node.port()
                        )
                );
            }
        }


        // ---------------------------------------------------------
        // 5. ELECTION MANAGER INITIALISATION
        // ---------------------------------------------------------

        // The ElectionManager monitors election timeouts.
        //
        // When a follower has not received valid leader activity
        // within its election timeout, it starts a new election.
        //
        // Vote requests are sent to the other cluster members.
        // A candidate becomes the leader after receiving
        // votes from a majority of the cluster.

        ElectionManager electionManager =
                new ElectionManager(raftNode, peers);


        // ---------------------------------------------------------
        // 6. CREATE AND START THE gRPC SERVER
        // ---------------------------------------------------------

        // Create a gRPC server that listens on the configured port.
        Server server = ServerBuilder.forPort(port)

                // Register the existing group chat service.
                // This service handles client chat requests.
                .addService(new ChatServiceImpl())

                // Register the consensus service.
                // This service handles incoming Raft vote requests
                // from other server nodes.
                .addService(new ConsensusServiceImpl(raftNode))

                // Build the server using the above configuration.
                .build()

                // Start listening for incoming network requests.
                .start();


        // ---------------------------------------------------------
        // 7. SERVER STARTUP INFORMATION
        // ---------------------------------------------------------

        // Display the node ID and listening port.
        // These messages help identify individual server processes
        // when running multiple nodes simultaneously.

        System.out.println("Node " + nodeId + " started.");
        System.out.println("Listening on port " + port);


        // ---------------------------------------------------------
        // 8. RESOURCE CLEANUP
        // ---------------------------------------------------------

        // Register a shutdown hook that runs when the JVM terminates.
        // This includes normal termination and pressing Ctrl+C.
        //
        // The shutdown hook releases network connections,
        // background threads and gRPC server resources.

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {

            System.out.println(
                    "Shutting down Node " + nodeId
            );

            // Stop election monitoring and close peer connections.
            electionManager.close();

            // Stop the gRPC server and terminate active requests.
            server.shutdownNow();

        }));


        // ---------------------------------------------------------
        // 9. START ELECTION MONITORING
        // ---------------------------------------------------------

        // Start the election manager only after the gRPC server
        // is ready to receive incoming requests.
        //
        // This allows the node to participate in leader elections.

        electionManager.start();


        // ---------------------------------------------------------
        // 10. KEEP THE SERVER RUNNING
        // ---------------------------------------------------------

        // Block the main thread until the gRPC server terminates.
        // Without this, the main method could finish prematurely.

        server.awaitTermination();
    }
}