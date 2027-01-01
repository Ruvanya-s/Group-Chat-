
package chat.faulttolerance;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import chat.config.NodeConfig;
import chat.config.NodeConfig.NodeInfo;
import chat.grpc.ChatServiceGrpc;
import chat.grpc.PingRequest;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

public class HeartbeatManager {

    private static final int HEARTBEAT_INTERVAL_SECONDS = 2;
    private static final int FAILURE_THRESHOLD = 3;

    private final int currentNodeId;
    private final FailureDetector failureDetector;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor();

    private final Map<Integer, ManagedChannel> channels =
            new ConcurrentHashMap<>();

    private final Map<Integer, Integer> missedHeartbeats =
            new ConcurrentHashMap<>();

    public HeartbeatManager(int currentNodeId,
                            FailureDetector failureDetector) {

        this.currentNodeId = currentNodeId;
        this.failureDetector = failureDetector;

        for (NodeInfo node : NodeConfig.getAllNodes()) {

            if (node.nodeId() == currentNodeId) {
                continue;
            }

            failureDetector.registerNode(node.nodeId());

            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress(node.host(), node.port())
                    .usePlaintext()
                    .build();

            channels.put(node.nodeId(), channel);
            missedHeartbeats.put(node.nodeId(), 0);
        }
    }

    public void start() {

        System.out.println("Heartbeat monitoring started for Node "
                + currentNodeId);

        scheduler.scheduleAtFixedRate(
                this::checkNodes,
                15,
                HEARTBEAT_INTERVAL_SECONDS,
                TimeUnit.SECONDS
        );
    }

    private void checkNodes() {

        for (Map.Entry<Integer, ManagedChannel> entry
                : channels.entrySet()) {

            int nodeId = entry.getKey();

            try {

                ChatServiceGrpc.newBlockingStub(entry.getValue())
                        .withDeadlineAfter(1, TimeUnit.SECONDS)
                        .ping(PingRequest.newBuilder()
                                .setMessage("Heartbeat from Node "
                                        + currentNodeId)
                                .build());

                missedHeartbeats.put(nodeId, 0);
                failureDetector.heartbeatReceived(nodeId);

            } catch (Exception e) {

                int missed = missedHeartbeats.merge(
                        nodeId, 1, Integer::sum);

                if (missed == 1) {
                    failureDetector.markSuspected(nodeId);
                }

                if (missed >= FAILURE_THRESHOLD) {
                    failureDetector.markFailed(nodeId);
                }
            }
        }
    }

    public void stop() {

        scheduler.shutdownNow();

        for (ManagedChannel channel : channels.values()) {
            channel.shutdownNow();
        }

        System.out.println("Heartbeat monitoring stopped.");
    }
}
