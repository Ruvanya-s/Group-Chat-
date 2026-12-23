/*Main Objective - maintain an ordered record of chat messages that can be replicated 
 across multiple servers consistently. */

package chat.replication;

import chat.grpc.ChatMessage;
import chat.grpc.replication.LogEntry;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class ReplicatedLog {

    // Stores all replicated log entries.
    private final List<LogEntry> entries = new ArrayList<>();

    // Highest committed log index.
    // Zero means no entries have been committed.
    private long commitIndex = 0;

    // Append a new entry to the local log.
    public synchronized LogEntry append(long term, ChatMessage message) {

        Objects.requireNonNull(message, "Message cannot be null");

        if (term <= 0 || term < getLastTerm()) 
        {
            throw new IllegalArgumentException("Invalid term");
        }

        //The next squential index is assigned automatically
        LogEntry entry = LogEntry.newBuilder()
                .setIndex(getLastIndex() + 1)
                .setTerm(term)
                .setMessage(message)
                .build();

        entries.add(entry);

        return entry;
    }

    // Return the last index in the log.
    public synchronized long getLastIndex() 
    {
        return entries.size();
    }

    // Return the term of the last entry.
    public synchronized long getLastTerm() 
    {

        if (entries.isEmpty()) {
            return 0;
        }

        return entries.get(entries.size() - 1).getTerm();
    }

    // Retrieve a particular log entry by its index.
    public synchronized LogEntry getEntry(long index) 
    {

        if (index < 1 || index > getLastIndex()) 
        {
            throw new IllegalArgumentException("Invalid log index: " + index);
        }

        return entries.get((int) index - 1);
    }

    // Return a copy of all entries.
    public synchronized List<LogEntry> getEntries() 
    {
        return List.copyOf(entries);
    }

    // Advance the committed position.
    public synchronized void commitTo(long index) {

        if (index < 0 || index > getLastIndex()) 
        {
            throw new IllegalArgumentException("Invalid commit index: " + index);
        }

        // The commit index must never move backwards.
        if (index > commitIndex) 
        {
            commitIndex = index;
        }
    }

    // Return the current commit index.
    public synchronized long getCommitIndex() 
    {
        return commitIndex;
    }

    // Return only committed chat messages.
    public synchronized List<ChatMessage> getCommittedMessages() 
    {

        return entries.stream()
                .limit(commitIndex)
                .map(LogEntry::getMessage)
                .toList();
    }


    // Accept log entries received from the leader.
    public synchronized boolean appendFromLeader(long prevLogIndex, long prevLogTerm, List<LogEntry> incomingEntries,long leaderCommit) {

        // 1. Validate the previous log index.
        if (prevLogIndex < 0|| prevLogIndex > getLastIndex()|| leaderCommit < 0) 
        {

            return false;
        }

        // 2. Check whether the previous log term matches.
        long localPrevTerm = prevLogIndex == 0 ? 0 : getEntry(prevLogIndex).getTerm();

        if (localPrevTerm != prevLogTerm) 
        {
            return false;
        }

        // 3. Validate all incoming entries.
        long expectedIndex = prevLogIndex + 1;
        long previousTerm = prevLogTerm;

        for (LogEntry entry : incomingEntries) 
        {

            if (entry.getIndex() != expectedIndex || entry.getTerm() <= 0 || entry.getTerm() < previousTerm || !entry.hasMessage()) 
            {

                return false;
            }

            expectedIndex++;
            previousTerm = entry.getTerm();
        }

        // 4. Find the first missing or conflicting entry.
        int firstChange = incomingEntries.size();

        for (int i = 0; i < incomingEntries.size(); i++) 
        {

            LogEntry incoming = incomingEntries.get(i);
            long index = incoming.getIndex();

            if (index > getLastIndex()) 
            {

                firstChange = i;
                break;
            }

            LogEntry existing = getEntry(index);

            // The same entry is already stored.
            if (existing.equals(incoming)) 
            {
                continue;
            }

            // Do not overwrite committed entries or accept
            // different entries with the same index and term.
            if (index <= commitIndex || existing.getTerm() == incoming.getTerm()) 
            {

                return false;
            }

            firstChange = i;
            break;
        }

        // 5. Replace conflicting uncommitted entries or append missing entries.
        if (firstChange < incomingEntries.size()) 
        {

            int startPosition = Math.toIntExact(
                    prevLogIndex + firstChange);

            entries.subList(startPosition, entries.size()).clear();

            entries.addAll(incomingEntries.subList(sfirstChange, incomingEntries.size()));
        }

        // 6. Update the follower's commit index.
        long matchedIndex =
                prevLogIndex + incomingEntries.size();

        commitTo(Math.min(leaderCommit, matchedIndex));

        return true;
    }


}