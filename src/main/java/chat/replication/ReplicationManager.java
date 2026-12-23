/* Main Objective : coordinates the entire replication process on the leader's side. */
package chat.replication;

import chat.grpc.ChatMessage;
import chat.grpc.replication.AppendEntriesRequest;
import chat.grpc.replication.AppendEntriesResponse;
import chat.grpc.replication.LogEntry;

import io.grpc.StatusRuntimeException;

import java.util.Map;

public class ReplicationManager 
{

    private final ReplicatedLog log;
    //each follower's node ID with its respective ReplicaClient 
    private final Map<Integer, ReplicaClient> followers;

    // Temporary values until consensus integration.
    private static final int LEADER_ID = 1;
    private static final long CURRENT_TERM = 1;

    public ReplicationManager(ReplicatedLog log,Map<Integer, ReplicaClient> followers) 
    {
        this.log = log;
        this.followers = Map.copyOf(followers);
    }

    public synchronized int replicateMessage(ChatMessage message) 
    {

        // 1. Append the message to the leader's log.
        // The leader must create the log entry before sending copies to its followers
        LogEntry entry = log.append(CURRENT_TERM, message);

        // 2. Identify the preceding log entry.
        long prevLogIndex = entry.getIndex() - 1;

        long prevLogTerm = prevLogIndex == 0 ? 0 : log.getEntry(prevLogIndex).getTerm();

        // 3. Construct the replication request.
        AppendEntriesRequest request =
                AppendEntriesRequest.newBuilder()
                        .setLeaderId(LEADER_ID)
                        .setTerm(CURRENT_TERM)
                        .setPrevLogIndex(prevLogIndex)
                        .setPrevLogTerm(prevLogTerm)
                        .addEntries(entry)
                        .setLeaderCommit(log.getCommitIndex())
                        .build();

        // The leader has already stored the entry.
        int successfulReplicas = 1;

        // 4. Send the entry to every follower.
        for (Map.Entry<Integer, ReplicaClient> follower : followers.entrySet())
        {

            int nodeId = follower.getKey();
            ReplicaClient client = follower.getValue();

            try {

                AppendEntriesResponse response = client.appendEntries(request);

                // 5. Validate the acknowledgement.
                if (response.getSuccess() && response.getTerm() == CURRENT_TERM && response.getMatchIndex() == entry.getIndex()) 
                {

                    successfulReplicas++;

                    System.out.println(
                            "Node " + nodeId
                            + " acknowledged entry "
                            + entry.getIndex());

                } else {

                    System.out.println(
                            "Node " + nodeId
                            + " rejected replication");
                }
            
            // to avoid the entire replication operation to fail
            } 
            catch (StatusRuntimeException e) 
            {

                System.out.println("Replication to Node " + nodeId + " failed: " + e.getStatus().getCode());
            }
        }

        System.out.println("Successful replicas: " + successfulReplicas);

        return successfulReplicas;
    }
}