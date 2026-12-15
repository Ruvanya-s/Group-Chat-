// Main Objective: Store chat history , prevent duplication
package chat.model;

import chat.grpc.ChatMessage;
import java.util.ArrayList;
import java.util.List;


public class MessageStore {

    // List to store the messages
    private final List<ChatMessage> messages = new ArrayList<>();

    // new message
    public synchronized boolean addMessage(ChatMessage message) {

        // Check whether this message already exists.
        if (containsMessage(message.getMessageId())) {
            return false;
        }

        // Add the new message to the list.
        messages.add(message);

        return true;
    }


     // Retrieve a copy of all stored chat messages.
    public synchronized List<ChatMessage> getMessages() 
    {

        return new ArrayList<>(messages);
    }

     //Check whether a message with the given ID exists for duplicated methods 
    public synchronized boolean containsMessage(String messageId) {

        for (ChatMessage message : messages) {

            if (message.getMessageId().equals(messageId)) {
                return true;
            }
        }

        return false;
    }

     //Return the total number of stored messages.
    public synchronized int size() {

        return messages.size();
    }
}
