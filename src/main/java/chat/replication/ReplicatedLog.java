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
}