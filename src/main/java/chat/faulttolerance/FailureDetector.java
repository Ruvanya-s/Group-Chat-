
package chat.faulttolerance;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class FailureDetector {

    private final Map<Integer, NodeStatus> nodeStatuses =
            new ConcurrentHashMap<>();

    public void registerNode(int nodeId) {
        nodeStatuses.putIfAbsent(nodeId, NodeStatus.ALIVE);
    }

    public void heartbeatReceived(int nodeId) {

        NodeStatus previousStatus =
                nodeStatuses.put(nodeId, NodeStatus.ALIVE);

        if (previousStatus == NodeStatus.FAILED ||
            previousStatus == NodeStatus.SUSPECTED) {

            System.out.println("Node " + nodeId
                    + " has RECOVERED and is now ALIVE!");
        }
    }

    public void markSuspected(int nodeId) {

        NodeStatus previousStatus =
                nodeStatuses.put(nodeId, NodeStatus.SUSPECTED);

        if (previousStatus != NodeStatus.SUSPECTED &&
            previousStatus != NodeStatus.FAILED) {

            System.out.println("Node " + nodeId
                    + " is suspected of failure.");
        }
    }

    public void markFailed(int nodeId) {

        NodeStatus previousStatus =
                nodeStatuses.put(nodeId, NodeStatus.FAILED);

        if (previousStatus != NodeStatus.FAILED) {
            System.out.println("Node " + nodeId + " has FAILED!");
        }
    }

    public NodeStatus getStatus(int nodeId) {
        return nodeStatuses.getOrDefault(nodeId, NodeStatus.FAILED);
    }

    public Map<Integer, NodeStatus> getAllStatuses() {
        return Map.copyOf(nodeStatuses);
    }
}
