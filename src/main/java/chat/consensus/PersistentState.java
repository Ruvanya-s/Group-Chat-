package chat.consensus;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Properties;

/**
 * Manages the persistent election state of a Raft node.
 *
 * Stores the current election term and the candidate
 * that the node voted for.
 *
 * Persistence ensures that a node does not forget its
 * previous election decisions after a restart.
 */
public final class PersistentState {

    // File used to store persistent election information.
    private final Path stateFile;

    // Current election term. Initially, no election has occurred.
    private long currentTerm = 0;

    // ID of the candidate voted for.
    // A value of -1 indicates that no vote has been cast.
    private int votedFor = -1;


    /**
     * Creates persistent storage for a production node
     * using the default data directory.
     *
     * @param nodeID Unique identifier of the node
     */
    public PersistentState(int nodeID) throws IOException {

        this(nodeID, Path.of("data"));
    }


    /**
     * Creates persistent storage using a custom directory.
     *
     * This constructor allows automated unit tests to use
     * temporary directories without modifying production data.
     *
     * @param nodeID Unique identifier of the node
     * @param baseDirectory Root directory for persistent storage
     */
    public PersistentState(int nodeID, Path baseDirectory)
            throws IOException {

        // Create a separate storage directory for each node.
        Path directory = baseDirectory.resolve("node-" + nodeID);

        // Create the directory if it does not already exist.
        Files.createDirectories(directory);

        // Define the persistent state file.
        stateFile = directory.resolve("raft-state.properties");

        // Restore previously saved election information.
        load();
    }


    /**
     * Loads the previously saved election state from disk.
     *
     * If the state file does not exist, the node retains
     * its initial term and voting values.
     */
    private void load() throws IOException {

        // A new node may not have a persistent state file.
        if (!Files.exists(stateFile)) {
            return;
        }

        Properties properties = new Properties();

        // Read the saved properties from disk.
        try (InputStream input = Files.newInputStream(stateFile)) {

            properties.load(input);
        }

        // Restore the previously recorded election term.
        currentTerm = Long.parseLong(
                properties.getProperty("currentTerm")
        );

        // Restore the candidate previously voted for.
        votedFor = Integer.parseInt(
                properties.getProperty("votedFor")
        );
    }


    /**
     * Updates and persists the election state.
     *
     * The synchronized keyword prevents multiple threads
     * from modifying the state simultaneously.
     *
     * @param term New election term
     * @param candidateID Candidate receiving the vote,
     *                    or -1 when no vote has been cast
     */
    public synchronized void update(long term, int candidateID)
            throws IOException {

        // Raft terms must never decrease.
        if (term < currentTerm) {

            throw new IllegalArgumentException(
                    "Term cannot decrease"
            );
        }

        // A node must not vote for two different candidates
        // during the same election term.
        if (term == currentTerm
                && votedFor != -1
                && candidateID != votedFor) {

            throw new IllegalStateException(
                    "Already voted in this term"
            );
        }

        // Prepare the new election state for storage.
        Properties properties = new Properties();

        properties.setProperty(
                "currentTerm",
                Long.toString(term)
        );

        properties.setProperty(
                "votedFor",
                Integer.toString(candidateID)
        );

        // Write to a temporary file first to avoid directly
        // overwriting the existing persistent state.
        Path temporaryFile =
                stateFile.resolveSibling("raft-state.tmp");

        // Save the updated properties to the temporary file.
        try (OutputStream output =
                     Files.newOutputStream(temporaryFile)) {

            properties.store(output, "Raft persistent state");
        }

        // Atomically replace the existing state file.
        // This reduces the risk of partially written state
        // if the server process crashes during an update.
        Files.move(
                temporaryFile,
                stateFile,
                StandardCopyOption.REPLACE_EXISTING,
                StandardCopyOption.ATOMIC_MOVE
        );

        // Update the in-memory values only after the
        // persistent state has been successfully saved.
        currentTerm = term;
        votedFor = candidateID;
    }


    /**
     * Returns the current election term.
     *
     * Synchronization ensures thread-safe access.
     */
    public synchronized long getCurrentTerm() {

        return currentTerm;
    }


    /**
     * Returns the candidate that the node voted for
     * during the current election term.
     *
     * A value of -1 indicates that no vote has been cast.
     */
    public synchronized int getVotedFor() {

        return votedFor;
    }
}