package chat.testing;

import chat.grpc.ChatMessage;
import chat.grpc.replication.LogEntry;
import chat.replication.ReplicatedLog;

import java.util.List;

public class ReplicationSafetyTest
{
    private static ChatMessage createMessage(String id)
    {
        return ChatMessage.newBuilder()
                .setMessageId(id)
                .setSender("TestUser")
                .setContent("Message " + id)
                .build();
    }

    private static void check(String testName, boolean passed)
    {
        if (!passed)
        {
            throw new AssertionError(testName + ": FAILED");
        }

        System.out.println(testName + ": PASSED");
    }

    public static void main(String[] args)
    {
        ReplicatedLog log = new ReplicatedLog();

        LogEntry entry1 = log.append(1, createMessage("M1"));
        LogEntry entry2 = log.append(1, createMessage("M2"));

        // Commit only the first entry.
        log.commitTo(1);

        // Test 1: Prevent overwriting a committed entry.
        LogEntry conflictingEntry1 = LogEntry.newBuilder()
                .setIndex(1)
                .setTerm(2)
                .setMessage(createMessage("Conflict1"))
                .build();

        boolean accepted = log.appendFromLeader(
                0, 0, List.of(conflictingEntry1), 1);

        check("Committed entry protection",
                !accepted && log.getEntry(1).equals(entry1));

        // Test 2: Reject an incorrect preceding log term.
        accepted = log.appendFromLeader(
                1, 99, List.of(entry2), 1);

        check("Previous term validation", !accepted);

        // Test 3: Reject a missing preceding entry.
        accepted = log.appendFromLeader(
                5, 1, List.of(), 1);

        check("Missing preceding entry validation", !accepted);

        // Test 4: Repeated replication must not create duplicates.
        accepted = log.appendFromLeader(
                1, 1, List.of(entry2), 1);

        check("Duplicate log entry prevention",
                accepted && log.getLastIndex() == 2);

        // Test 5: Uncommitted messages must not be visible.
        check("Committed message visibility",
                log.getCommittedMessages().size() == 1);

        // Test 6: Prevent commitment beyond the matching prefix.
        log.appendFromLeader(1, 1, List.of(), 10);

        check("Commit index boundary",
                log.getCommitIndex() == 1);

        // Test 7: Replace a conflicting uncommitted entry.
        LogEntry replacement = LogEntry.newBuilder()
                .setIndex(2)
                .setTerm(2)
                .setMessage(createMessage("Replacement"))
                .build();

        accepted = log.appendFromLeader(
                1, 1, List.of(replacement), 1);

        check("Uncommitted entry replacement",
                accepted
                && log.getEntry(2).equals(replacement)
                && log.getLastIndex() == 2
                && log.getCommitIndex() == 1);

        // Test 8: Commit index must never move backwards.
        log.commitTo(2);
        log.commitTo(1);

        check("Monotonic commit index",
                log.getCommitIndex() == 2);

        System.out.println("\nALL SAFETY TESTS PASSED");
    }
}