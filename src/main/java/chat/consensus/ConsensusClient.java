package chat.consensus;

import java.util.concurrent.TimeUnit;

import chat.consensus.grpc.ConsensusServiceGrpc;
import chat.consensus.grpc.VoteRequest;
import chat.consensus.grpc.VoteResponse;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

public class ConsensusClient implements AutoCloseable {

    private final ManagedChannel channel;

    private final ConsensusServiceGrpc
            .ConsensusServiceBlockingStub stub;

    public ConsensusClient(String host, int port) {

        channel = ManagedChannelBuilder
                .forAddress(host, port)
                .usePlaintext()
                .build();

        stub = ConsensusServiceGrpc
                .newBlockingStub(channel);
    }

    public VoteResponse requestVote(VoteRequest request) {

        try {

            return stub
                    .withDeadlineAfter(300, TimeUnit.MILLISECONDS)
                    .requestVote(request);

        } catch (StatusRuntimeException e) {

            System.out.println(
                    "[ConsensusClient] Vote request failed: "
                    + e.getStatus().getCode()
            );

            return null;
        }
    }

    @Override
    public void close() {

        channel.shutdownNow();
    }
}