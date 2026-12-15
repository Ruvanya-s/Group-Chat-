
package chat.client;

import chat.grpc.ChatServiceGrpc;
import chat.grpc.PingRequest;
import chat.grpc.PingResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.concurrent.TimeUnit;
/**
 * Main Objective: Establish the communication with chat server using gRPC,
 * send a Ping request, receive the server response, and safely terminate the 
 * communication channel
 */
public class ChatClient {

    public static void main(String[] args) throws InterruptedException {

        //Create a communication channel to connect to the chat server. Localhost using port 50051
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 50051)
                .usePlaintext()
                .build();

        try {

            //Create a blocking stub to send a synchronous request to the server. clients waits for the server response.
            ChatServiceGrpc.ChatServiceBlockingStub stub =
                    ChatServiceGrpc.newBlockingStub(channel);

            //Sending a ping request. Set maximum time of 5 seconds for the response.        
            PingRequest request = PingRequest.newBuilder()
                    .setMessage("Hello from Ruvanya")
                    .build();

            PingResponse response = stub
                    .withDeadlineAfter(5, TimeUnit.SECONDS)
                    .ping(request);

            //Display the response received from the server        
            System.out.println(response.getMessage());

        } finally {
            //Shutdown the communication channel
            channel.shutdown();

            //Wait 5 seconds and force shutdown the channel if does not terminate.
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        }
    }
}

