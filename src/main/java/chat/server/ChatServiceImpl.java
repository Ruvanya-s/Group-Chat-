//Main Objective: How operations work

package chat.server;

import chat.grpc.ChatServiceGrpc;
import chat.grpc.PingRequest;
import chat.grpc.PingResponse;
import io.grpc.stub.StreamObserver;

public class ChatServiceImpl
        extends ChatServiceGrpc.ChatServiceImplBase {

    @Override
    public void ping(PingRequest request,StreamObserver<PingResponse> responseObserver) 
    {

    	// extract the message sent by the client 
        String message = request.getMessage();

        System.out.println("Received from client: " + message);

        //Response sent to the client 
        PingResponse response = PingResponse.newBuilder()
                .setMessage("Server received: " + message)
                .build();

        // Send the response to the client
        responseObserver.onNext(response);
        // Indicate that the RPC has completed successfully.
        responseObserver.onCompleted();
    }
}
