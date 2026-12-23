/*Main Objective : To receive replication requests from the leader, 
validate and store the incoming log entries, and send an acknowledgement back to the leader. */

package chat.replication;

import chat.grpc.replication.AppendEntriesRequest;
import chat.grpc.replication.AppendEntriesResponse;
import chat.grpc.replication.LogEntry;
import chat.grpc.replication.ReplicationServiceGrpc;

import io.grpc.stub.StreamObserver;

public class ReplicationServiceImpl extends ReplicationServiceGrpc.ReplicationServiceImplBase 
{

    private final ReplicatedLog log;

    // Temporary values until consensus integration.
    private static final int LEADER_ID = 1;
    private static final long CURRENT_TERM = 1;

    public ReplicationServiceImpl(ReplicatedLog log) {

        this.log = log;
    }

    @Override
    public void appendEntries(
            AppendEntriesRequest request,
            StreamObserver<AppendEntriesResponse> responseObserver) {

        boolean success = false;

        // Validate leader and term.
        if (request.getLeaderId() == LEADER_ID
                && request.getTerm() == CURRENT_TERM
                && request.getPrevLogTerm() <= CURRENT_TERM) {

            boolean validTerms = true;

            // Reject entries from an invalid future term.
            for (LogEntry entry : request.getEntriesList()) {

                if (entry.getTerm() > CURRENT_TERM) {

                    validTerms = false;
                    break;
                }
            }

            // Pass valid entries to the replicated log.
            if (validTerms) {

                success = log.appendFromLeader(
                        request.getPrevLogIndex(),
                        request.getPrevLogTerm(),
                        request.getEntriesList(),
                        request.getLeaderCommit()
                );
            }
        }

        // Highest log index confirmed by the request.
        long matchIndex = success
                ? request.getPrevLogIndex()
                    + request.getEntriesCount()
                : 0;

        // Build the acknowledgement.
        AppendEntriesResponse response =
                AppendEntriesResponse.newBuilder()
                        .setTerm(CURRENT_TERM)
                        .setSuccess(success)
                        .setMatchIndex(matchIndex)
                        .build();

        System.out.println(
                "Replication success: " + success
                + " | Match index: " + matchIndex
                + " | Commit index: " + log.getCommitIndex()
        );

        // Return the acknowledgement to the leader.
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}