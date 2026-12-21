package chat.consensus;

import java.io.IOException;

import chat.consensus.grpc.ConsensusServiceGrpc;
import chat.consensus.grpc.VoteRequest;
import chat.consensus.grpc.VoteResponse;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;

public class ConsensusServiceImpl
        extends ConsensusServiceGrpc.ConsensusServiceImplBase {

    private final RaftNode raftNode;

    public ConsensusServiceImpl(RaftNode raftNode) {

        this.raftNode = raftNode;
    }

    @Override
    public void requestVote(
            VoteRequest request,
            StreamObserver<VoteResponse> responseObserver) {

        try {

            VoteResponse response =
                    raftNode.handleVoteRequest(request);

            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (IOException e) {

            responseObserver.onError(
                    Status.INTERNAL
                            .withDescription("Unable to persist vote")
                            .withCause(e)
                            .asRuntimeException()
            );
        }
    }
}