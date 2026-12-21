package chat.consensus;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Supplier;

import chat.consensus.grpc.VoteRequest;
import chat.consensus.grpc.VoteResponse;

/**
 * Implements the core Raft consensus and leader election logic
 * for a node in the distributed group chat system.
 *
 * Responsibilities:
 *
 * 1. Manage follower, candidate and leader states.
 * 2. Initiate leader elections.
 * 3. Manage election terms.
 * 4. Process incoming vote requests.
 * 5. Count votes and determine majority agreement.
 * 6. Prevent duplicate voting.
 * 7. Validate candidate log freshness.
 * 8. Process leader heartbeats.
 * 9. Maintain persistent election state.
 *
 * Synchronization is used to ensure thread-safe access
 * when multiple gRPC requests arrive concurrently.
 */
public class RaftNode {

    // =========================================================
    // 1. NODE CONFIGURATION
    // =========================================================

    // Unique identifier of the current node.
    private final int nodeId;

    // Minimum number of votes required to become leader.
    private final int majority;

    // Persistent storage for election terms and votes.
    private final PersistentState persistentState;

    // IDs of all nodes belonging to the cluster.
    private final Set<Integer> members;


    // =========================================================
    // 2. VOLATILE ELECTION STATE
    // =========================================================

    // Every node initially starts as a follower.
    private NodeState state = NodeState.FOLLOWER;

    // Current known leader.
    // A value of -1 indicates that no leader is known.
    private int leaderId = -1;

    // Stores unique voter IDs during an election.
    // A HashSet prevents duplicate votes from being counted.
    private final Set<Integer> votesReceived = new HashSet<>();

    // Records the most recent election-related activity.
    // nanoTime is used to measure elapsed time independently
    // of changes to the system wall clock.
    private long lastActivity = System.nanoTime();


    // =========================================================
    // 3. REPLICATION LOG INFORMATION
    // =========================================================

    /**
     * Represents the position of the last entry in a node's log.
     *
     * @param index Index of the last log entry
     * @param term Election term of the last log entry
     */
    public record LogPosition(long index, long term) {}

    // Supplies the latest log position from the replication module.
    private final Supplier<LogPosition> logPosition;


    // =========================================================
    // 4. CONSTRUCTORS
    // =========================================================

    /**
     * Creates a Raft node for production use.
     *
     * Uses the default data directory for persistent storage.
     *
     * @param nodeId Unique identifier of the current node
     * @param members IDs of all nodes in the cluster
     * @param logPosition Supplier of the latest log position
     */
    public RaftNode(
            int nodeId,
            Set<Integer> members,
            Supplier<LogPosition> logPosition)
            throws IOException {

        this(nodeId, members, logPosition, Path.of("data"));
    }


    /**
     * Creates a Raft node using a custom storage directory.
     *
     * This constructor allows automated unit tests to use
     * temporary storage without modifying production data.
     *
     * @param nodeId Unique identifier of the current node
     * @param members IDs of all nodes in the cluster
     * @param logPosition Supplier of the latest log position
     * @param baseDirectory Root directory for persistent storage
     */
    public RaftNode(
            int nodeId,
            Set<Integer> members,
            Supplier<LogPosition> logPosition,
            Path baseDirectory)
            throws IOException {

        this.nodeId = nodeId;

        // Create an immutable copy of cluster membership.
        this.members = Set.copyOf(members);

        // Ensure that this node belongs to the cluster.
        if (!this.members.contains(nodeId)) {

            throw new IllegalArgumentException("Unknown node");
        }

        // Calculate the majority required to win an election.
        // For five nodes: (5 / 2) + 1 = 3 votes.
        this.majority = this.members.size() / 2 + 1;

        // Store the supplier used to obtain log information.
        this.logPosition = logPosition;

        // Restore persistent election information from disk.
        this.persistentState =
                new PersistentState(nodeId, baseDirectory);

        log("Started as FOLLOWER");
    }


    // =========================================================
    // 5. STARTING A LEADER ELECTION
    // =========================================================

    /**
     * Starts a new leader election.
     *
     * The node increments its current term, becomes a candidate,
     * votes for itself and prepares a RequestVote message.
     *
     * @return VoteRequest to be sent to other cluster members,
     *         or null if the node is already the leader
     */
    public synchronized VoteRequest startElection()
            throws IOException {

        // An existing leader does not initiate another election.
        if (state == NodeState.LEADER) {

            return null;
        }

        // Increment the election term.
        long newTerm = persistentState.getCurrentTerm() + 1;

        // Persist the new term and self-vote before proceeding.
        persistentState.update(newTerm, nodeId);

        // Transition from follower or candidate to candidate.
        state = NodeState.CANDIDATE;

        // No leader is currently known in the new term.
        leaderId = -1;

        // Clear votes belonging to previous elections.
        votesReceived.clear();

        // Every candidate initially votes for itself.
        votesReceived.add(nodeId);

        // Reset election activity.
        lastActivity = System.nanoTime();

        log("Started election for term " + newTerm);

        // Obtain the latest replication log position.
        LogPosition position = logPosition.get();

        // Check whether the self-vote is sufficient.
        // This also supports a single-node cluster.
        checkMajority();

        // Construct the RequestVote RPC message.
        return VoteRequest.newBuilder()
                .setTerm(newTerm)
                .setCandidateId(nodeId)
                .setLastLogIndex(position.index())
                .setLastLogTerm(position.term())
                .build();
    }


    // =========================================================
    // 6. PROCESSING INCOMING VOTE REQUESTS
    // =========================================================

    /**
     * Processes a RequestVote RPC received from another node.
     *
     * A vote is granted only when:
     *
     * 1. The candidate belongs to the cluster.
     * 2. The candidate's term is not outdated.
     * 3. This node has not voted for another candidate
     *    during the same term.
     * 4. The candidate's log is sufficiently up to date.
     *
     * @param request Incoming vote request
     * @return Response indicating whether the vote was granted
     */
    public synchronized VoteResponse handleVoteRequest(
            VoteRequest request) throws IOException {

        long currentTerm = persistentState.getCurrentTerm();

        // Reject unknown candidates and outdated election terms.
        if (!members.contains(request.getCandidateId())
                || request.getTerm() < currentTerm) {

            return voteResponse(false);
        }

        // A higher term indicates that this node's term is outdated.
        // Update the term and transition to follower.
        if (request.getTerm() > currentTerm) {

            stepDown(request.getTerm());
        }

        // Retrieve the candidate previously voted for.
        int votedFor = persistentState.getVotedFor();

        // Obtain the current node's latest log position.
        LogPosition position = logPosition.get();

        /*
         * Raft log freshness rule:
         *
         * A candidate's log is considered up to date if:
         *
         * - Its last log term is greater than the local log term.
         *
         * OR
         *
         * - Both last log terms are equal and the candidate's
         *   last log index is greater than or equal to the
         *   local last log index.
         */
        boolean upToDate =
                request.getLastLogTerm() > position.term()
                || (request.getLastLogTerm() == position.term()
                && request.getLastLogIndex() >= position.index());

        // A node may vote only once per term.
        // Repeated requests from the same candidate are permitted.
        boolean canVote =
                (votedFor == -1
                || votedFor == request.getCandidateId())
                && upToDate;

        if (canVote) {

            // Persist the vote before returning a successful response.
            // This prevents double voting after a process restart.
            persistentState.update(
                    request.getTerm(),
                    request.getCandidateId()
            );

            // Reset election activity after granting a vote.
            lastActivity = System.nanoTime();

            log("Voted for Node " + request.getCandidateId());
        }

        // Return the final voting decision.
        return voteResponse(canVote);
    }


    /**
     * Constructs a VoteResponse containing the current
     * election term and voting decision.
     *
     * @param granted Whether the vote was granted
     * @return Constructed VoteResponse message
     */
    private VoteResponse voteResponse(boolean granted) {

        return VoteResponse.newBuilder()
                .setTerm(persistentState.getCurrentTerm())
                .setVoteGranted(granted)
                .build();
    }


    // =========================================================
    // 7. PROCESSING RECEIVED VOTES
    // =========================================================

    /**
     * Processes a vote response received from another node.
     *
     * Only valid votes belonging to the current election
     * are counted towards the required majority.
     *
     * @param voterId ID of the responding node
     * @param electionTerm Term of the original vote request
     * @param response Vote response received from the node
     */
    public synchronized void receiveVote(
            int voterId,
            long electionTerm,
            VoteResponse response) throws IOException {

        // Ignore responses from nodes outside the cluster.
        if (!members.contains(voterId)) {

            return;
        }

        // A higher response term indicates that this node
        // must abandon its current leadership or candidacy.
        if (response.getTerm() > getCurrentTerm()) {

            stepDown(response.getTerm());

            return;
        }

        // Ignore responses that do not belong to the
        // current active election.
        if (state != NodeState.CANDIDATE
                || electionTerm != getCurrentTerm()
                || response.getTerm() != getCurrentTerm()) {

            return;
        }

        // Count only successfully granted votes.
        if (response.getVoteGranted()) {

            // HashSet.add() returns false for duplicate voter IDs.
            // Therefore, each node's vote is counted only once.
            if (votesReceived.add(voterId)) {

                log("Vote received from Node " + voterId);
            }

            // Determine whether the candidate has won the election.
            checkMajority();
        }
    }


    // =========================================================
    // 8. MAJORITY AGREEMENT AND LEADER TRANSITION
    // =========================================================

    /**
     * Checks whether the candidate has received enough
     * unique votes to become the leader.
     *
     * In a five-node cluster, at least three votes are required.
     *
     * Majority voting and the one-vote-per-term rule together
     * enforce Raft's election safety property.
     *
     * This method is called from synchronized methods.
     */
    private void checkMajority() {

        if (state == NodeState.CANDIDATE
                && votesReceived.size() >= majority) {

            // Transition from candidate to leader.
            state = NodeState.LEADER;

            // Register this node as the current leader.
            leaderId = nodeId;

            log("BECAME LEADER with "
                    + votesReceived.size() + " votes");
        }
    }


    // =========================================================
    // 9. TRANSITIONING TO FOLLOWER
    // =========================================================

    /**
     * Causes the node to abandon its current leadership
     * or candidacy and transition to follower.
     *
     * When a higher term is received, the new term is
     * persisted and the previous voting decision is cleared.
     *
     * @param term Election term associated with the transition
     */
    public synchronized void stepDown(long term)
            throws IOException {

        // Ignore requests associated with outdated terms.
        if (term < getCurrentTerm()) {

            return;
        }

        // Persist a higher term and reset the voting decision.
        if (term > getCurrentTerm()) {

            persistentState.update(term, -1);
        }

        // Transition to follower.
        state = NodeState.FOLLOWER;

        // Clear the currently known leader.
        leaderId = -1;

        // Remove votes associated with the abandoned election.
        votesReceived.clear();

        // Reset election activity.
        lastActivity = System.nanoTime();

        log("Became FOLLOWER");
    }


    // =========================================================
    // 10. HEARTBEAT INTEGRATION
    // =========================================================

    /**
     * Processes a heartbeat received from a leader.
     *
     * Provides an integration interface for the fault
     * tolerance and failure detection module.
     *
     * A valid heartbeat identifies the current leader
     * and resets election activity.
     *
     * @param term Election term of the sending leader
     * @param leader ID of the sending leader
     * @return true if the heartbeat is accepted
     */
    public synchronized boolean receiveHeartbeat(
            long term, int leader) throws IOException {

        // Reject heartbeats from unknown nodes or outdated terms.
        if (!members.contains(leader)
                || term < getCurrentTerm()) {

            return false;
        }

        // Recognise a higher election term.
        if (term > getCurrentTerm()) {

            stepDown(term);
        }

        // Reject conflicting leaders within the same term.
        if (state == NodeState.LEADER && leader != nodeId) {

            return false;
        }

        // Ignore conflicting leader identities.
        if (leaderId != -1 && leaderId != leader) {

            return false;
        }

        // Reject a heartbeat claiming to come from this node
        // unless this node is actually the current leader.
        if (leader == nodeId) {

            // Do not accidentally demote a leader when
            // processing its own heartbeat.
            return state == NodeState.LEADER;
        }

        // Recognise the valid leader and become a follower.
        state = NodeState.FOLLOWER;

        leaderId = leader;

        // Abandon any active election.
        votesReceived.clear();

        // Reset election activity to prevent unnecessary elections.
        lastActivity = System.nanoTime();

        return true;
    }


    // =========================================================
    // 11. PUBLIC STATE ACCESS METHODS
    // =========================================================

    /**
     * Returns the current persistent election term.
     */
    public synchronized long getCurrentTerm() {

        return persistentState.getCurrentTerm();
    }


    /**
     * Returns the current node state:
     * FOLLOWER, CANDIDATE or LEADER.
     */
    public synchronized NodeState getState() {

        return state;
    }


    /**
     * Returns the ID of the currently known leader.
     *
     * Returns -1 if no leader is currently known.
     */
    public synchronized int getLeaderId() {

        return leaderId;
    }


    /**
     * Determines whether the current node is the leader.
     */
    public synchronized boolean isLeader() {

        return state == NodeState.LEADER;
    }


    /**
     * Returns the unique identifier of this node.
     *
     * Synchronization is unnecessary because nodeId
     * is immutable after construction.
     */
    public int getNodeId() {

        return nodeId;
    }


    /**
     * Returns the most recent election-related activity time.
     *
     * Used by ElectionManager to calculate elapsed time
     * and determine whether an election timeout has occurred.
     */
    public synchronized long getLastActivity() {

        return lastActivity;
    }


    // =========================================================
    // 12. CONSENSUS EVENT LOGGING
    // =========================================================

    /**
     * Prints consensus-related events to the console.
     *
     * Includes the node ID, election term and current state
     * to assist with debugging, testing and evaluation.
     *
     * @param message Description of the consensus event
     */
    private void log(String message) {

        System.out.println(
                "[Node " + nodeId
                + " | Term " + getCurrentTerm()
                + " | " + state + "] "
                + message
        );
    }
}