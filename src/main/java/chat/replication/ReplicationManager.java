/* Main Objective : coordinates the entire replication process on the leader's side. 
    Majority based commitment
*/
package chat.replication;

import chat.config.NodeConfig;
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


    // Calculate the required majority.
    private int getMajority() 
    {
        return (NodeConfig.getAllNodes().size() / 2) + 1;
    }


    // Replicate a message and attempt to commit it.
    public synchronized boolean replicateAndCommit(ChatMessage message) 
    {

        // Replicate the message and count acknowledgements.
        int acknowledgements = replicateMessage(message);

        // Obtain the index of the newly appended entry.
        long index = log.getLastIndex();

        // Check whether the required majority is reached.
        if (acknowledgements < getMajority())
        {

            System.out.println("Entry " + index + " remains uncommitted. ACKs: " + acknowledgements);

            return false;
        }

        // Only commit a new entry from the current term.
        if (log.getEntry(index).getTerm() != CURRENT_TERM) 
        {

            return false;
        }

        // Advance the leader's commit index.
        log.commitTo(index);

        System.out.println( "Entry " + index+ " committed successfully. ACKs: " + acknowledgements);

        // Inform followers about the new commit index.
        broadcastCommit();

        return true;
    }


    // Notify followers of the updated commit index.
    private void broadcastCommit() 
    {

        long commitIndex = log.getCommitIndex();

        if (commitIndex == 0) {return;}

        long commitTerm = log.getEntry(commitIndex).getTerm();

        // Create a request without any new log entries.
        AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                        .setLeaderId(LEADER_ID) // since we are still using a the temporarily assigned leader
                        .setTerm(CURRENT_TERM)
                        .setPrevLogIndex(commitIndex)
                        .setPrevLogTerm(commitTerm)
                        .setLeaderCommit(commitIndex)
                        .build();

        // Send commitment information to the followers.
        for (Map.Entry<Integer, ReplicaClient> peer : followers.entrySet()) {

            int followerId = peer.getKey();

            try {

                AppendEntriesResponse response = peer.getValue().appendEntries(request);

                if (response.getSuccess()) {

                    System.out.println("Node " + followerId + " received commit notification for index " + commitIndex);

                } else {

                    System.out.println("Node " + followerId + " rejected commit notification");
                }

            } catch (StatusRuntimeException e) {

                System.out.println(
                        "Commit notification to Node " + followerId + " failed");
            }
        }
    }

    // Close all follower gRPC connections.
    public synchronized void close() 
    {

        for (ReplicaClient client : followers.values()) {

            client.close();
        }
    }
}