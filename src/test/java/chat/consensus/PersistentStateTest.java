package chat.consensus;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for the persistent election state of a Raft node.
 *
 * Verifies that election terms and voting decisions
 * are correctly maintained across node restarts.
 */
class PersistentStateTest {

    // JUnit creates an isolated temporary directory for each test.
    // This prevents tests from modifying production server data.
    @TempDir
    Path temporaryDirectory;


    /**
     * T01: Verify the initial state of a newly created node.
     */
    @Test
    void testInitialState() throws IOException {

        PersistentState state =
                new PersistentState(1, temporaryDirectory);

        assertEquals(0, state.getCurrentTerm());
        assertEquals(-1, state.getVotedFor());
    }


    /**
     * T02: Verify that election terms and votes can be updated.
     */
    @Test
    void testStateUpdate() throws IOException {

        PersistentState state =
                new PersistentState(1, temporaryDirectory);

        state.update(1, 2);

        assertEquals(1, state.getCurrentTerm());
        assertEquals(2, state.getVotedFor());
    }


    /**
     * T03: Verify that the election term survives a node restart.
     */
    @Test
    void testTermPersistence() throws IOException {

        PersistentState original =
                new PersistentState(1, temporaryDirectory);

        original.update(5, 2);

        // Recreate the object using the same storage directory.
        PersistentState restarted =
                new PersistentState(1, temporaryDirectory);

        assertEquals(5, restarted.getCurrentTerm());
    }


    /**
     * T04: Verify that a voting decision survives a node restart.
     */
    @Test
    void testVotePersistence() throws IOException {

        PersistentState original =
                new PersistentState(1, temporaryDirectory);

        original.update(3, 4);

        PersistentState restarted =
                new PersistentState(1, temporaryDirectory);

        assertEquals(4, restarted.getVotedFor());
    }


    /**
     * T05: Verify that election terms cannot decrease.
     */
    @Test
    void testRejectLowerTerm() throws IOException {

        PersistentState state =
                new PersistentState(1, temporaryDirectory);

        state.update(5, 2);

        assertThrows(
                IllegalArgumentException.class,
                () -> state.update(4, 3)
        );

        assertEquals(5, state.getCurrentTerm());
        assertEquals(2, state.getVotedFor());
    }


    /**
     * T06: Verify that a node cannot vote for two
     * different candidates during the same term.
     */
    @Test
    void testPreventDoubleVoting() throws IOException {

        PersistentState state =
                new PersistentState(1, temporaryDirectory);

        state.update(2, 3);

        assertThrows(
                IllegalStateException.class,
                () -> state.update(2, 4)
        );

        assertEquals(3, state.getVotedFor());
    }


    /**
     * T07: Verify that a repeated vote for the same
     * candidate in the same term is permitted.
     */
    @Test
    void testRepeatedVoteForSameCandidate() throws IOException {

        PersistentState state =
                new PersistentState(1, temporaryDirectory);

        state.update(2, 3);

        assertDoesNotThrow(() -> state.update(2, 3));

        assertEquals(3, state.getVotedFor());
    }


    /**
     * T08: Verify that a new term permits a new voting decision.
     */
    @Test
    void testVotingInNewTerm() throws IOException {

        PersistentState state =
                new PersistentState(1, temporaryDirectory);

        state.update(1, 2);
        state.update(2, 4);

        assertEquals(2, state.getCurrentTerm());
        assertEquals(4, state.getVotedFor());
    }


    /**
     * T09: Verify that restarting a node does not allow
     * it to vote for another candidate in the same term.
     */
    @Test
    void testDoubleVotingAfterRestart() throws IOException {

        PersistentState original =
                new PersistentState(1, temporaryDirectory);

        original.update(3, 2);

        PersistentState restarted =
                new PersistentState(1, temporaryDirectory);

        assertThrows(
                IllegalStateException.class,
                () -> restarted.update(3, 4)
        );

        assertEquals(2, restarted.getVotedFor());
    }


    /**
     * T10: Verify that different nodes maintain
     * independent persistent election states.
     */
    @Test
    void testIndependentNodeStorage() throws IOException {

        PersistentState node1 =
                new PersistentState(1, temporaryDirectory);

        PersistentState node2 =
                new PersistentState(2, temporaryDirectory);

        node1.update(3, 4);
        node2.update(5, 2);

        assertEquals(3, node1.getCurrentTerm());
        assertEquals(4, node1.getVotedFor());

        assertEquals(5, node2.getCurrentTerm());
        assertEquals(2, node2.getVotedFor());
    }
}