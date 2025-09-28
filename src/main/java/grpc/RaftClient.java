package grpc;

import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.nio.NioEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.socket.nio.NioSocketChannel;
import raft.RaftProto;
import raft.RaftServiceGrpc;
import raftAlgorithm.Node;
import raftAlgorithm.NodeState;

import java.util.List;
import java.util.concurrent.TimeUnit;

public class RaftClient {
    private final Node node;

    public RaftClient(Node node) {
        this.node = node;
    }
    public RaftProto.JoinResponse sendJoinRequest(String targetAddress, RaftProto.JoinRequest request) throws InvalidProtocolBufferException {

//        targetAddress = targetAddress.replaceFirst("^/+", "");
        String[] parts = targetAddress.split(":");
        String host = parts[0].trim();
        int port = Integer.parseInt(parts[1].trim());
        System.out.println("ManagedChannel connecting to host='" + host + "', port=" + port);
        System.out.print("Host raw bytes: ");

        for (byte b : host.getBytes()) {
            System.out.print(String.format("0x%02X ", b));
        }
        System.out.println();
        byte[] serializedRequest = request.toByteArray();

        RaftProto.JoinRequest deserializedRequest = RaftProto.JoinRequest.parseFrom(serializedRequest);
        System.out.println("Deserialized request: " + deserializedRequest);
//
        ManagedChannel channel = ManagedChannelBuilder.forAddress(host,port)
               .usePlaintext()
                .build();

//        ManagedChannelBuilder<?> builder = NettyChannelBuilder
//                .forAddress(host, port)
//                .usePlaintext()
//                .enableRetry()
//                .keepAliveTime(10, TimeUnit.SECONDS);

//        ManagedChannel channel = builder.build();


        try {
            RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);
            RaftProto.JoinResponse response = stub.join(request);
            System.out.println("Response received: " + response);
            return response;
        } catch (Exception e) {
            node.getLogger().severe("Failed to send join request to " + targetAddress + ": " + e.getMessage());
            e.printStackTrace();
            System.out.println("XXXXX" + e.getCause().getMessage());
            throw e;
        } finally {
            channel.shutdown();
        }
    }

    public void updatePeerList(String peer, List<String> updatedPeers) {
        String[] parts = peer.split(":");
        String host = parts[0];
        int port = Integer.parseInt(parts[1]);

        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();

        RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);

        try {
            RaftProto.UpdatePeersRequest request = RaftProto.UpdatePeersRequest.newBuilder()
                    .addAllPeers(updatedPeers)
                    .build();
            RaftProto.UpdatePeersResponse response = stub.updatePeers(request);
            if (response.getSuccess()) {
                node.getLogger().info("Successfully updated peer list on " + peer);
            }
        } catch (Exception e) {
            node.getLogger().severe("Failed to update peer list for " + peer + ": " + e.getMessage());
        } finally {
            channel.shutdown();
        }
    }


    public static void main(String[] args) throws Exception {
            if (args.length != 1) {
                System.out.println("Usage: java RaftClient <leaderAddress>");
                return;
            }

            String leaderAddress = args[0];
            String[] parts = leaderAddress.split(":");
            String host = parts[0];
            int port = Integer.parseInt(parts[1]);

            ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
                    .usePlaintext()
                    .build();

            RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);

            RaftProto.AppendEntriesRequest request = RaftProto.AppendEntriesRequest.newBuilder()
                    .setLeaderId("Leader1")
                    .setTerm(1)
                    .build();

            try {
                RaftProto.AppendEntriesResponse response = stub.appendEntries(request);
                System.out.println("AppendEntries response: " + response.getSuccess());
            } finally {
                channel.shutdown();
            }

    }

    public void sendAppendEntries(String peerAddress, RaftProto.AppendEntriesRequest request) {
//        if (node.getState() == NodeState.DEAD) {
//            System.out.println("Node " + node.getPort() + " is dead. Skipping AppendEntries for " + peerAddress);
//            return;
//        }
        //node.applyDelay();
        String[] parts = peerAddress.split(":");
        String host = parts[0];
        int port = Integer.parseInt(parts[1]);

        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();

        RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);

        try {
            RaftProto.AppendEntriesRequest.Builder requestBuilder = request.toBuilder();

            if (node.isDelayChanged()) {
                requestBuilder.setCommunicationDelay(node.getNewDelayInMs())
                        .setElectionTimeoutMin(node.getNewElectionTimeoutMin())
                        .setElectionTimeoutMax(node.getNewElectionTimeoutMax())
                        .setHeartbeatInterval(node.getNewHeartbeatInterval());
            }

            RaftProto.AppendEntriesRequest updatedRequest = requestBuilder.build();
            RaftProto.AppendEntriesResponse response = stub.appendEntries(updatedRequest);

            if (response.getTerm() > node.getCurrentTerm()) {
                // Higher term detected
                node.setCurrentTerm(response.getTerm());
                node.setState(NodeState.FOLLOWER);
                node.setVotedFor(null);
            } else if (response.getSuccess()) {
                // Update indices on success
                int sentIndex = request.getPrevLogIndex() + request.getEntriesCount();
                node.handleAppendEntriesResponse(peerAddress, response, sentIndex);
                node.pendingDelayAcknowledgments.remove(peerAddress);
            } else {
                if (node.getState() == NodeState.DEAD) {
                    System.out.println("Node " + peerAddress + " is dead. Ignoring AppendEntries.");
                    node.pendingDelayAcknowledgments.remove(peerAddress);
                } else {
                // Decrement nextIndex and retry
                int currentNextIndex = node.getNextIndex().getOrDefault(peerAddress, 1);
                node.getNextIndex().put(peerAddress, Math.max(1, currentNextIndex - 1));
                node.getLogger().info("Log inconsistency for follower " + peerAddress + ". Retrying...");
                }
            }
        } catch (Exception e) {
            node.getLogger().severe("Failed to send AppendEntries to " + peerAddress);
            node.pendingDelayAcknowledgments.remove(peerAddress);
        } finally {
            channel.shutdown();
        }

    }

    public void sendRequestVote(String peerAddress, RaftProto.RequestVoteRequest request) {
//        if (node.getState() == NodeState.DEAD) {
//            System.out.println("Node " + node.getPort() + " is dead. Skipping RequestVote for " + peerAddress);
//            return;
//        }
        node.applyDelay();
        String[] parts = peerAddress.split(":");
        String host = parts[0];
        int port = Integer.parseInt(parts[1]);

        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();

        RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);

        try {
            RaftProto.RequestVoteResponse response = stub.requestVote(request);
            System.out.println("Vote response from " + peerAddress + ": " +
                    (response.getVoteGranted() ? "Granted" : "Denied") +
                    " for term " + response.getTerm());

            // Update term if peer has a higher term
            if (response.getTerm() > node.getCurrentTerm()) {
                node.setCurrentTerm(response.getTerm());
                node.setState(NodeState.FOLLOWER);
                node.setVotedFor(null);
            }

            if (response.getVoteGranted()) {
                synchronized (node) {
                    node.recordVote(peerAddress);
                }
            }
        } catch (Exception e) {
            System.err.println("Node " + peerAddress + " unavailable. Retrying...");
        } finally {
            channel.shutdown();
        }
    }

}
