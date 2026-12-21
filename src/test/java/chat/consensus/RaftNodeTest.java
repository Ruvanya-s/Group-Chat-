package chat.consensus;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import chat.consensus.grpc.VoteRequest;
import chat.consensus.grpc.VoteResponse;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Automated unit tests for the Raft consensus module.
 *
 * Tests leader election, majority voting, election safety,
 * term management, log freshness, persistent state
 * and heartbeat reception.
 *
 * These tests do not require running gRPC servers
 * or the other distributed system modules.
 */
class RaftNodeTest {

    // Five-node cluster used throughout the tests.
    private static final Set<Integer> MEMBERS =
            Set.of(1, 2, 3, 4, 5);

    // Isolated storage directory created by JUnit.
    @TempDir
    Path temporaryDirectory;

    // Node being tested.
    private RaftNode node;


    // =========================================================
    // 1. TEST INITIALISATION AND HELPER METHODS
    // =========================================================

    /**
     * Creates a fresh Raft node before every test.
     */
    @BeforeEach
    void setUp() throws IOException {

        node = createNode(1);
    }


    /**
     * Creates a node with an initially empty replication log.
     */
    private RaftNode createNode(int nodeId)
            throws IOException {

        return new RaftNode(
                nodeId,
                MEMBERS,
                () -> new RaftNode.LogPosition(0, 0),
                temporaryDirectory
        );
    }


    /**
     * Constructs a simulated incoming vote request.
     */
    private VoteRequest voteRequest(
            long term,
            int candidateId,
            long lastLogIndex,
            long lastLogTerm) {

        return VoteRequest.newBuilder()
                .setTerm(term)
                .setCandidateId(candidateId)
                .setLastLogIndex(lastLogIndex)
                .setLastLogTerm(lastLogTerm)
                .build();
    }


    /**
     * Constructs a simulated vote response.
     */
    private VoteResponse voteResponse(
            long term,
            boolean granted) {

        return VoteResponse.newBuilder()
                .setTerm(term)
                .setVoteGranted(granted)
                .build();
    }


    /**
     * Elects the test node using three votes:
     * its own vote and votes from Nodes 2 and 3.
     */
    private void electLeader() throws IOException {

        node.startElection();

        long term = node.getCurrentTerm();

        node.receiveVote(
                2, term, voteResponse(term, true)
        );

        node.receiveVote(
                3, term, voteResponse(term, true)
        );

        assertTrue(node.isLeader());
    }


    // =========================================================
    // 2. NODE INITIALISATION AND ELECTION TESTS
    // =========================================================

    /**
     * R01: A newly created node must start as a follower.
     */
    @Test
    void testInitialFollowerState() {

        assertEquals(NodeState.FOLLOWER, node.getState());
        assertEquals(0, node.getCurrentTerm());
        assertEquals(-1, node.getLeaderId());
        assertFalse(node.isLeader());
    }


    /**
     * R02: Starting an election must transition
     * the node from follower to candidate.
     */
    @Test
    void testStartElection() throws IOException {

        VoteRequest request = node.startElection();

        assertEquals(NodeState.CANDIDATE, node.getState());
        assertEquals(1, node.getCurrentTerm());

        assertNotNull(request);
        assertEquals(1, request.getCandidateId());
        assertEquals(1, request.getTerm());
    }


    /**
     * R03: A candidate must persist its self-vote
     * when starting an election.
     */
    @Test
    void testSelfVoting() throws IOException {

        node.startElection();

        PersistentState savedState =
                new PersistentState(1, temporaryDirectory);

        assertEquals(1, savedState.getCurrentTerm());
        assertEquals(1, savedState.getVotedFor());
    }


    /**
     * R04: Every new election must increment the term.
     */
    @Test
    void testElectionTermIncrement() throws IOException {

        node.startElection();

        assertEquals(1, node.getCurrentTerm());

        node.startElection();

        assertEquals(2, node.getCurrentTerm());
    }


    // =========================================================
    // 3. MAJORITY VOTING TESTS
    // =========================================================

    /**
     * R05: Three votes must be sufficient to elect
     * a leader in a five-node cluster.
     */
    @Test
    void testMajorityElection() throws IOException {

        electLeader();

        assertEquals(NodeState.LEADER, node.getState());
        assertEquals(1, node.getLeaderId());
        assertTrue(node.isLeader());
    }


    /**
     * R06: Two votes must not be sufficient to elect
     * a leader in a five-node cluster.
     */
    @Test
    void testInsufficientVotes() throws IOException {

        node.startElection();

        node.receiveVote(
                2, 1, voteResponse(1, true)
        );

        assertEquals(NodeState.CANDIDATE, node.getState());
        assertFalse(node.isLeader());
    }


    /**
     * R07: Duplicate votes must not be counted twice.
     */
    @Test
    void testDuplicateVotes() throws IOException {

        node.startElection();

        node.receiveVote(
                2, 1, voteResponse(1, true)
        );

        // Simulate a duplicate response from Node 2.
        node.receiveVote(
                2, 1, voteResponse(1, true)
        );

        assertFalse(node.isLeader());

        // A vote from a different node completes the majority.
        node.receiveVote(
                3, 1, voteResponse(1, true)
        );

        assertTrue(node.isLeader());
    }


    /**
     * R08: Rejected votes must not contribute
     * towards the election majority.
     */
    @Test
    void testRejectedVotes() throws IOException {

        node.startElection();

        node.receiveVote(
                2, 1, voteResponse(1, false)
        );

        node.receiveVote(
                3, 1, voteResponse(1, false)
        );

        assertFalse(node.isLeader());
    }


    /**
     * R09: Votes from unknown nodes must be ignored.
     */
    @Test
    void testUnknownVoter() throws IOException {

        node.startElection();

        node.receiveVote(
                99, 1, voteResponse(1, true)
        );

        node.receiveVote(
                100, 1, voteResponse(1, true)
        );

        assertFalse(node.isLeader());
    }


    // =========================================================
    // 4. TERM MANAGEMENT TESTS
    // =========================================================

    /**
     * R10: Vote requests from outdated terms
     * must be rejected.
     */
    @Test
    void testRejectOutdatedTerm() throws IOException {

        node.startElection();

        VoteResponse response = node.handleVoteRequest(
                voteRequest(0, 2, 0, 0)
        );

        assertFalse(response.getVoteGranted());
        assertEquals(1, response.getTerm());
    }


    /**
     * R11: A leader must become a follower when
     * it receives a valid request with a higher term.
     */
    @Test
    void testHigherTermStepDown() throws IOException {

        electLeader();

        VoteResponse response = node.handleVoteRequest(
                voteRequest(2, 4, 0, 0)
        );

        assertEquals(NodeState.FOLLOWER, node.getState());
        assertEquals(2, node.getCurrentTerm());
        assertTrue(response.getVoteGranted());
    }


    /**
     * R12: Vote responses from previous elections
     * must not affect the current election.
     */
    @Test
    void testIgnoreOldVoteResponses() throws IOException {

        node.startElection();
        node.startElection();

        // These responses belong to Term 1, not Term 2.
        node.receiveVote(
                2, 1, voteResponse(1, true)
        );

        node.receiveVote(
                3, 1, voteResponse(1, true)
        );

        assertEquals(2, node.getCurrentTerm());
        assertFalse(node.isLeader());
    }


    /**
     * R13: A higher-term vote response must cause
     * the candidate to abandon its election.
     */
    @Test
    void testHigherTermVoteResponse() throws IOException {

        node.startElection();

        node.receiveVote(
                2, 1, voteResponse(5, false)
        );

        assertEquals(5, node.getCurrentTerm());
        assertEquals(NodeState.FOLLOWER, node.getState());
    }


    // =========================================================
    // 5. ELECTION SAFETY TESTS
    // =========================================================

    /**
     * R14: A follower must not vote for two different
     * candidates during the same election term.
     */
    @Test
    void testPreventDoubleVoting() throws IOException {

        VoteResponse first = node.handleVoteRequest(
                voteRequest(1, 2, 0, 0)
        );

        VoteResponse second = node.handleVoteRequest(
                voteRequest(1, 3, 0, 0)
        );

        assertTrue(first.getVoteGranted());
        assertFalse(second.getVoteGranted());
    }


    /**
     * R15: Repeated requests from the same candidate
     * may receive the same successful voting decision.
     */
    @Test
    void testRepeatedVoteRequest() throws IOException {

        VoteRequest request = voteRequest(1, 2, 0, 0);

        assertTrue(
                node.handleVoteRequest(request).getVoteGranted()
        );

        assertTrue(
                node.handleVoteRequest(request).getVoteGranted()
        );
    }


    /**
     * R16: Candidates outside the cluster must be rejected.
     */
    @Test
    void testUnknownCandidate() throws IOException {

        VoteResponse response = node.handleVoteRequest(
                voteRequest(1, 99, 0, 0)
        );

        assertFalse(response.getVoteGranted());
    }


    /**
     * R17: Two competing candidates cannot both obtain
     * a majority during the same election term.
     *
     * Simulates five nodes and competing vote requests.
     */
    @Test
    void testSingleLeaderPerTerm() throws IOException {

        RaftNode node1 = node;
        RaftNode node2 = createNode(2);
        RaftNode node3 = createNode(3);
        RaftNode node4 = createNode(4);
        RaftNode node5 = createNode(5);

        // Nodes 1 and 2 both become candidates in Term 1.
        VoteRequest request1 = node1.startElection();
        VoteRequest request2 = node2.startElection();

        // Nodes 3 and 4 vote for Candidate 1.
        node1.receiveVote(
                3, 1, node3.handleVoteRequest(request1)
        );

        node1.receiveVote(
                4, 1, node4.handleVoteRequest(request1)
        );

        // Node 5 votes for Candidate 2.
        node2.receiveVote(
                5, 1, node5.handleVoteRequest(request2)
        );

        // Candidate 2 attempts to obtain another vote
        // from Node 3, which has already voted.
        node2.receiveVote(
                3, 1, node3.handleVoteRequest(request2)
        );

        assertTrue(node1.isLeader());
        assertFalse(node2.isLeader());

        assertEquals(1, node1.getCurrentTerm());
        assertEquals(1, node2.getCurrentTerm());
    }


    // =========================================================
    // 6. LOG FRESHNESS TESTS
    // =========================================================

    /**
     * R18: A candidate with an older log term
     * must not receive a vote.
     */
    @Test
    void testRejectOlderLogTerm() throws IOException {

        RaftNode follower = new RaftNode(
                2,
                MEMBERS,
                () -> new RaftNode.LogPosition(10, 3),
                temporaryDirectory
        );

        VoteResponse response = follower.handleVoteRequest(
                voteRequest(4, 1, 20, 2)
        );

        // A longer log does not compensate for an older log term.
        assertFalse(response.getVoteGranted());
    }


    /**
     * R19: When log terms are equal, a candidate
     * with a shorter log must be rejected.
     */
    @Test
    void testRejectShorterLog() throws IOException {

        RaftNode follower = new RaftNode(
                2,
                MEMBERS,
                () -> new RaftNode.LogPosition(10, 3),
                temporaryDirectory
        );

        VoteResponse response = follower.handleVoteRequest(
                voteRequest(4, 1, 8, 3)
        );

        assertFalse(response.getVoteGranted());
    }


    /**
     * R20: A candidate with a newer log term
     * is eligible to receive a vote.
     */
    @Test
    void testAcceptNewerLogTerm() throws IOException {

        RaftNode follower = new RaftNode(
                2,
                MEMBERS,
                () -> new RaftNode.LogPosition(10, 3),
                temporaryDirectory
        );

        VoteResponse response = follower.handleVoteRequest(
                voteRequest(5, 1, 8, 4)
        );

        assertTrue(response.getVoteGranted());
    }


    // =========================================================
    // 7. HEARTBEAT RECEPTION TESTS
    // =========================================================

    /**
     * R21: A valid heartbeat must identify the current leader.
     */
    @Test
    void testValidHeartbeat() throws IOException {

        boolean accepted = node.receiveHeartbeat(1, 2);

        assertTrue(accepted);
        assertEquals(2, node.getLeaderId());
        assertEquals(1, node.getCurrentTerm());
        assertEquals(NodeState.FOLLOWER, node.getState());
    }


    /**
     * R22: Heartbeats from outdated terms must be rejected.
     */
    @Test
    void testRejectOutdatedHeartbeat() throws IOException {

        node.startElection();

        boolean accepted = node.receiveHeartbeat(0, 2);

        assertFalse(accepted);
        assertEquals(1, node.getCurrentTerm());
    }


    /**
     * R23: A valid heartbeat must cause a candidate
     * to abandon its election and become a follower.
     */
    @Test
    void testCandidateReceivesHeartbeat() throws IOException {

        node.startElection();

        boolean accepted = node.receiveHeartbeat(1, 2);

        assertTrue(accepted);
        assertEquals(NodeState.FOLLOWER, node.getState());
        assertEquals(2, node.getLeaderId());
    }


    /**
     * R24: A heartbeat from a higher-term leader
     * must cause the existing leader to step down.
     */
    @Test
    void testHigherTermHeartbeat() throws IOException {

        electLeader();

        boolean accepted = node.receiveHeartbeat(2, 4);

        assertTrue(accepted);
        assertFalse(node.isLeader());
        assertEquals(2, node.getCurrentTerm());
        assertEquals(4, node.getLeaderId());
    }


    /**
     * R25: A leader receiving its own heartbeat
     * must not accidentally become a follower.
     */
    @Test
    void testSelfHeartbeat() throws IOException {

        electLeader();

        assertTrue(node.receiveHeartbeat(1, 1));
        assertTrue(node.isLeader());
    }


    /**
     * R26: Heartbeats from unknown nodes must be rejected.
     */
    @Test
    void testUnknownHeartbeatSender() throws IOException {

        assertFalse(node.receiveHeartbeat(1, 99));
        assertEquals(-1, node.getLeaderId());
    }


    /**
     * R27: A conflicting leader in the same term
     * must not replace the already recognised leader.
     */
    @Test
    void testConflictingHeartbeat() throws IOException {

        assertTrue(node.receiveHeartbeat(1, 2));
        assertFalse(node.receiveHeartbeat(1, 3));

        assertEquals(2, node.getLeaderId());
    }


    // =========================================================
    // 8. RESTART AND RECOVERY TESTS
    // =========================================================

    /**
     * R28: A restarted node must retain its election term
     * and initially return to the follower state.
     */
    @Test
    void testRestartRetainsTerm() throws IOException {

        node.startElection();
        node.startElection();

        RaftNode restarted = createNode(1);

        assertEquals(2, restarted.getCurrentTerm());
        assertEquals(NodeState.FOLLOWER, restarted.getState());
    }


    /**
     * R29: Restarting a node must not allow it to vote
     * for a different candidate in the same term.
     */
    @Test
    void testRestartPreventsDoubleVoting() throws IOException {

        VoteResponse first = node.handleVoteRequest(
                voteRequest(1, 2, 0, 0)
        );

        assertTrue(first.getVoteGranted());

        // Recreate the node using its existing persistent storage.
        RaftNode restarted = createNode(1);

        VoteResponse second = restarted.handleVoteRequest(
                voteRequest(1, 3, 0, 0)
        );

        assertFalse(second.getVoteGranted());
    }


    /**
     * R30: A new leader can be elected after the
     * previous leader becomes unavailable.
     *
     * Simulates the old leader being excluded from
     * the next election.
     */
    @Test
    void testLeaderReElection() throws IOException {

        electLeader();

        // Simulate the original leader becoming unavailable.
        RaftNode node2 = createNode(2);
        RaftNode node3 = createNode(3);
        RaftNode node4 = createNode(4);

        // Inform surviving nodes of the previous leader.
        node2.receiveHeartbeat(1, 1);
        node3.receiveHeartbeat(1, 1);
        node4.receiveHeartbeat(1, 1);

        // Simulate election timeout after leader failure.
        VoteRequest request = node2.startElection();

        node2.receiveVote(
                3, 2, node3.handleVoteRequest(request)
        );

        node2.receiveVote(
                4, 2, node4.handleVoteRequest(request)
        );

        assertTrue(node2.isLeader());
        assertEquals(2, node2.getCurrentTerm());
        assertEquals(2, node2.getLeaderId());
    }
}