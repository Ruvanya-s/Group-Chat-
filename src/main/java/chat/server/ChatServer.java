// Main objective: Listening to the incoming client requests but does not process the chat messages.
package chat.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;

public class ChatServer {

    public static void main(String[] args) throws Exception {
    	//node ID , default is 1 
        int nodeId = args.length > 0 ? Integer.parseInt(args[0]) : 1;
        
        // port number , default is 50051
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 50051;
        
        // Create and start gRPC server 
        // specifies which port the server should listen to 
        Server server = ServerBuilder.forPort(port)
                .addService(new ChatServiceImpl())
                //Creates the actual server object using all the configurations 
                .build() 
                //Start listening for incoming requests
                .start();
        
        System.out.println("Node " + nodeId + " started.");
        System.out.println("Listening on port " + port);

        // Keep the server running to receive client requests 
        server.awaitTermination();
    }
}
