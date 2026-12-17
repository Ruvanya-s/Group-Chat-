
package chat.config;

import java.util.List;

public class NodeConfig {

    // Information about a server node
    public record NodeInfo(int nodeId, String host, int port) {}

    // Shared configuration for all five nodes
    private static final List<NodeInfo> NODES = List.of(
        new NodeInfo(1, "localhost", 50051),
        new NodeInfo(2, "localhost", 50052),
        new NodeInfo(3, "localhost", 50053),
        new NodeInfo(4, "localhost", 50054),
        new NodeInfo(5, "localhost", 50055)
    );

    // Get all configured nodes
    public static List<NodeInfo> getAllNodes() {
        return NODES;
    }

    // Get configuration of a specific node
    public static NodeInfo getNode(int nodeId) {
        return NODES.stream()
                .filter(node -> node.nodeId() == nodeId)
                .findFirst()
                .orElseThrow(() ->
                    new IllegalArgumentException("Invalid node ID: " + nodeId));
    }

    // Get the port of a specific node
    public static int getPort(int nodeId) {
        return getNode(nodeId).port();
    }

    // Get the host address of a specific node
    public static String getHost(int nodeId) {
        return getNode(nodeId).host();
    }
}
