package chat.testing;

import chat.grpc.ChatMessage;
import chat.replication.*;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.UUID;

public class FollowerSynchronizationTest
{
    // Start a follower with its own local replicated log.
    private static Server startFollower(
            int nodeId, ReplicatedLog log) throws Exception
    {
        return ServerBuilder
                .forPort(15050 + nodeId)
                .addService(new ReplicationServiceImpl(log))
                .build()
                .start();
    }

    // Create a test message.
    private static ChatMessage createMessage(String content)
    {
        return ChatMessage.newBuilder()
                .setMessageId(UUID.randomUUID().toString())
                .setSender("TestUser")
                .setContent(content)
                .build();
    }

    // Compare the actual replicated logs and commit indexes.
    private static boolean sameState(
            ReplicatedLog leader, ReplicatedLog follower)
    {
        return leader.getEntries().equals(follower.getEntries())
                && leader.getCommitIndex()
                        == follower.getCommitIndex();
    }

    public static void main(String[] args) throws Exception
    {
        ReplicatedLog leaderLog = new ReplicatedLog();
        ReplicatedLog log2 = new ReplicatedLog();
        ReplicatedLog log3 = new ReplicatedLog();
        ReplicatedLog log4 = new ReplicatedLog();
        ReplicatedLog log5 = new ReplicatedLog();

        List<Server> servers = new ArrayList<>();

        Map<Integer, ReplicaClient> followers =
                new LinkedHashMap<>();

        for (int nodeId = 2; nodeId <= 5; nodeId++)
        {
            followers.put(nodeId, new ReplicaClient("localhost", 15050 + nodeId));
        }

        ReplicationManager manager =
                new ReplicationManager(leaderLog, followers);

        try
        {
            // Initially start only Nodes 2 and 3.
            servers.add(startFollower(2, log2));
            servers.add(startFollower(3, log3));

            System.out.println("Nodes 4 and 5 are offline.");

            boolean first = manager.replicateAndCommit(
                    createMessage("Message 1"));

            boolean second = manager.replicateAndCommit(
                    createMessage("Message 2"));

            System.out.println("Node 4 entries before recovery: "
                    + log4.getLastIndex());

            System.out.println("Node 5 entries before recovery: "
                    + log5.getLastIndex());

            // Test 1: Recover Node 4 and submit a new message.
            servers.add(startFollower(4, log4));

            Thread.sleep(5000);

            boolean third = manager.replicateAndCommit(
                    createMessage("Message 3"));

            boolean test1 = first && second && third
                    && sameState(leaderLog, log4);

            System.out.println(
                    "Node 4 entries after recovery: "
                    + log4.getLastIndex());

            System.out.println(
                    "Automatic catch-up: "
                    + (test1 ? "PASSED" : "FAILED"));

            // Test 2: Recover Node 5 without sending a new message.
            servers.add(startFollower(5, log5));

            Thread.sleep(5000);

            boolean synced = manager.synchronizeFollower(5);

            boolean test2 = synced
                    && sameState(leaderLog, log5);

            System.out.println(
                    "Node 5 entries after recovery: "
                    + log5.getLastIndex());

            System.out.println(
                    "Explicit synchronization: "
                    + (test2 ? "PASSED" : "FAILED"));

            // Verify consistency of every follower.
            boolean test3 = sameState(leaderLog, log2)
                    && sameState(leaderLog, log3)
                    && sameState(leaderLog, log4)
                    && sameState(leaderLog, log5);

            System.out.println(
                    "Cluster log consistency: "
                    + (test3 ? "PASSED" : "FAILED"));

            if (test1 && test2 && test3)
            {
                System.out.println("ALL TESTS PASSED");
            }
            else
            {
                System.out.println("TEST FAILED");
            }
        }
        finally
        {
            manager.close();

            for (Server server : servers)
            {
                server.shutdownNow();
            }
        }
    }
}