package chat.consensus;

import java.io.IOException;
import java.util.Map;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import chat.consensus.grpc.VoteRequest;
import chat.consensus.grpc.VoteResponse;

public class ElectionManager implements AutoCloseable {

    private final RaftNode raftNode;

    private final Map<Integer, ConsensusClient> peers;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor();

    private final ExecutorService voteExecutor =
            Executors.newCachedThreadPool();

    private long electionTimeout;

    private boolean started = false;

    public ElectionManager(
            RaftNode raftNode,
            Map<Integer, ConsensusClient> peers) {

        this.raftNode = raftNode;
        this.peers = Map.copyOf(peers);

        resetElectionTimeout();
    }

    private void resetElectionTimeout() {

        electionTimeout = TimeUnit.MILLISECONDS.toNanos(
                ThreadLocalRandom.current()
                        .nextLong(800, 1501)
        );
    }

    public synchronized void start() {

        if (started) {
            return;
        }

        started = true;

        scheduler.scheduleWithFixedDelay(
                this::checkElectionTimeout,
                50,
                50,
                TimeUnit.MILLISECONDS
        );
    }

    private void checkElectionTimeout() {

        try {

            VoteRequest request;

            synchronized (raftNode) {

                if (raftNode.isLeader()) {
                    return;
                }

                long elapsed =
                        System.nanoTime()
                        - raftNode.getLastActivity();

                if (elapsed < electionTimeout) {
                    return;
                }

                request = raftNode.startElection();

                resetElectionTimeout();
            }

            if (request == null) {
                return;
            }

            for (Map.Entry<Integer, ConsensusClient> peer
                    : peers.entrySet()) {

                int peerId = peer.getKey();

                if (peerId == raftNode.getNodeId()) {
                    continue;
                }

                ConsensusClient client = peer.getValue();

                voteExecutor.submit(() ->
                        requestVote(peerId, client, request)
                );
            }

        } catch (IOException | RuntimeException e) {

            System.err.println(
                    "[ElectionManager] Election failed: "
                    + e.getMessage()
            );
        }
    }

    private void requestVote(
            int peerId,
            ConsensusClient client,
            VoteRequest request) {

        VoteResponse response = client.requestVote(request);

        if (response == null) {
            return;
        }

        try {

            raftNode.receiveVote(
                    peerId,
                    request.getTerm(),
                    response
            );

        } catch (IOException e) {

            System.err.println(
                    "[ElectionManager] State update failed: "
                    + e.getMessage()
            );
        }
    }

    @Override
    public void close() {

        scheduler.shutdownNow();

        voteExecutor.shutdownNow();

        for (ConsensusClient client : peers.values()) {
            client.close();
        }
    }
}