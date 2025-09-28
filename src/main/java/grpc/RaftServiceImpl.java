package grpc;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import raft.RaftProto;
import raft.RaftServiceGrpc;
import raftAlgorithm.Node;
import raftAlgorithm.NodeState;

import java.util.ArrayList;
import java.util.List;

public class RaftServiceImpl extends RaftServiceGrpc.RaftServiceImplBase {
    private final Node node;
    public RaftServiceImpl(Node node) {
        this.node = node;
    }

    @Override
    public void updatePeers(RaftProto.UpdatePeersRequest request, StreamObserver<RaftProto.UpdatePeersResponse> responseObserver) {
        List<String> updatedPeers = request.getPeersList();

        synchronized (node) {
            node.updatePeers(updatedPeers);
            node.getLogger().info("Peer list updated via UpdatePeers RPC: " + updatedPeers);
        }

        responseObserver.onNext(RaftProto.UpdatePeersResponse.newBuilder().setSuccess(true).build());
        responseObserver.onCompleted();
    }

    @Override
    public void join(RaftProto.JoinRequest request, StreamObserver<RaftProto.JoinResponse> responseObserver) {
        try{
            if (request == null || request.getAddress().isEmpty()) {
                throw new IllegalArgumentException("Invalid node ID in request");
            }

            String joiningNodeAddress = request.getAddress();
            System.out.println("here");
        synchronized (node) {
            node.getLogger().info("Received join request from: " + joiningNodeAddress);
            node.getLogger().info("Current peers before update: " + node.getPeers());

            // Add the joining node to the peer list if not already present
            if (!node.getPeers().contains(joiningNodeAddress)) {
                node.addPeer(joiningNodeAddress);
                node.getLogger().info("Added joining node to peers: " + joiningNodeAddress);
            }

            // Prepare response with the updated peer list
            List<String> responsePeers = new ArrayList<>(node.getPeers());
            responsePeers.remove(joiningNodeAddress); // Exclude the joining node itself
            responsePeers.add(node.getIpAddress()+":"+node.getPort());

            ///propagating new node to all
            List<String> responsePeersForNeighbors = new ArrayList<>(node.getPeers());
            RaftClient raftClient = new RaftClient(node);
            for (String peer : node.getPeers()) {
                if (!peer.equals(joiningNodeAddress) && !peer.equals(node.getIpAddress() + ":" + node.getPort())) {
                    responsePeersForNeighbors.remove(peer);
                    responsePeersForNeighbors.add(joiningNodeAddress);
                    node.getLogger().info("Notifying peer " + peer + " about the updated peer list: " + responsePeersForNeighbors);
                    raftClient.updatePeerList(peer, responsePeersForNeighbors);
                }
            }

            node.getLogger().info("Peers sent in join response: " + responsePeers);

            // Respond with the updated peer list
            RaftProto.JoinResponse response = RaftProto.JoinResponse.newBuilder()
                    .setSuccess(true)
                    .addAllPeers(responsePeers)
                    .setDelayInMs(node.getDelayInMs())
                    .setElectionTimeoutMin(node.getElectionTimeoutMin())
                    .setElectionTimeoutMax(node.getElectionTimeoutMax())
                    .setHeartbeatInterval(node.getHeartbeatInterval())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }}catch (Exception e){
            e.printStackTrace();
            Status status = Status.fromThrowable(e);
            System.err.println("Error status: " + status);
            responseObserver.onError(status.asRuntimeException());
        }
    }


    /**
     * @param request heartbeat or log entry from Leader
     * @param responseObserver
     * Ensures leader's log consistency check,
     * after receiving heartbeat from leader, node becomes a follower
     */
    @Override
    public void appendEntries(RaftProto.AppendEntriesRequest request,
                              StreamObserver<RaftProto.AppendEntriesResponse> responseObserver) {

        if (node.getState() == NodeState.DEAD) {
            String errorMessage = "Node " + node.getPort() + " is DEAD and cannot process AppendEntries.";
            System.err.println(errorMessage);
            responseObserver.onError(new IllegalStateException(errorMessage));
            return;
        }
        node.applyDelay();
        if (request.hasCommunicationDelay()) {
            System.out.println("["+node.getCurrentTimestamp()+"] I received communication delay of "+ request.getCommunicationDelay());
            node.setDelayInMs(request.getCommunicationDelay());
            node.setElectionTimeoutRange(request.getElectionTimeoutMin(), request.getElectionTimeoutMax());
            node.setHeartbeatInterval(request.getHeartbeatInterval());

            node.resetElectionTimeout(() -> {
                System.out.println("[" + node.getCurrentTimestamp() + "] Election timeout triggered on node " + node.getPort());
                node.startElection();
            });

        }


        boolean success = true;
        System.out.println("Received AppendEntries from leader " + request.getLeaderId() +
                ": term=" + request.getTerm() +
                ", prevLogIndex=" + request.getPrevLogIndex() +
                ", prevLogTerm=" + request.getPrevLogTerm() +
                ", entriesCount=" + request.getEntriesList().size() +
                ", leaderCommit=" + request.getLeaderCommit());

        // Update term and become FOLLOWER if necessary
        if (request.getTerm() > node.getCurrentTerm()) {
            System.out.println("Updating term to " + request.getTerm() + " and becoming FOLLOWER.");
            node.setCurrentTerm(request.getTerm());
            node.setState(NodeState.FOLLOWER);
            node.setVotedFor(null);
            node.setCurrentLeader(request.getLeaderId());
        } else if (request.getTerm() < node.getCurrentTerm()) {
            success = false;
            System.out.println("AppendEntries term " + request.getTerm() + " is outdated. Ignoring.");
        }

        // handling log consistency
        if (success) {
            node.setCurrentLeader(request.getLeaderId());
            //make followers prevIndex a property perhaps?
            if (node.getLog().isEmpty()) {
                if (request.getPrevLogIndex() == -1 || request.getPrevLogIndex() == 0) {
                    // Leader's log is empty, proceed to append entries if any
                    System.out.println("Follower's log is empty. Proceeding to append entries.");
                } else {
                    // Mismatch in log initialization
                    success = false;
                    System.out.println("Log inconsistency: Follower's log is empty but leader expects prevLogIndex " + request.getPrevLogIndex());
                }
            } else if (request.getPrevLogIndex() >= 0 &&
                request.getPrevLogIndex() < node.getLog().size() &&
                node.getLog().get(request.getPrevLogIndex()).getTerm() != request.getPrevLogTerm()) {
                success = false;
                System.out.println("Log inconsistency: term mismatch at prevLogIndex " +
                request.getPrevLogIndex() + ": expected " +
                node.getLog().get(request.getPrevLogIndex()).getTerm() +
                ", got " + request.getPrevLogTerm());
            }

        }

        // If consistent, append new entries
        if (success) {
            //removing conflicting logs if any
            while (node.getLog().size() > request.getPrevLogIndex() +1) {
                node.getLog().remove(node.getLog().size() - 1);
                System.out.println("Removed conflicting entry at index " + (node.getLog().size()));
            }

            if (!request.getEntriesList().isEmpty()) {
                node.getLog().addAll(request.getEntriesList());
                System.out.println("Appended new log entries: " + request.getEntriesList());
                node.printNodeState();
            }
            int oldCommitIndex=node.getCommitIndex();
            // Update commit index
            if (request.getLeaderCommit() > node.getCommitIndex()) {
                int lastReplicatedIndex = node.getLog().size() - 1;
                if (request.getLeaderCommit() <= lastReplicatedIndex + 1) {
                    // Update commit index if leaderCommit is within the follower's replicated log range

                    node.setCommitIndex(request.getLeaderCommit());
                    System.out.println("Updated commitIndex to " + request.getLeaderCommit());
                    for (int i = oldCommitIndex; i < node.getCommitIndex(); i++) {
                        RaftProto.LogEntry entry = node.getLog().get(i);
                        try {
                            System.out.println("Applying command to state machine: " + entry.getCommand());
                            node.getStateMachine().applyCommand(entry.getCommand());
                        } catch (Exception e) {
                            System.err.println("Error applying command to state machine: " + e.getMessage());
                            e.printStackTrace();
                        }
                    }
                    node.printNodeState();
                } else {
                    System.out.println("Cannot update commitIndex. Log is incomplete. Last replicated index: " + lastReplicatedIndex);
                }
            }
        }

        // Reset election timeout if AppendEntries is successful
        if (success) {
            node.resetElectionTimeout(() -> {
                System.out.println(node.getPort() + " election timeout triggered. Starting a new election...");
                node.startElection();
            });
        }

        // Respond to the leader
        RaftProto.AppendEntriesResponse response = RaftProto.AppendEntriesResponse.newBuilder()
                .setSuccess(success)
                .setTerm(node.getCurrentTerm())
                .build();

        System.out.println("Responding to leader " + request.getLeaderId() + ": success=" + success);
        node.applyDelay();
        responseObserver.onNext(response);  //sends the response object to the caller
        responseObserver.onCompleted();//signals that response has been sent
    }

    /**
     * @param request
     * @param responseObserver
     * Compares candidate's log term and index to follower's, grants vote
     * if candidate's log is at least as up-to-date
     */
    @Override
    public void requestVote(RaftProto.RequestVoteRequest request,
                            StreamObserver<RaftProto.RequestVoteResponse> responseObserver) {
        System.out.println("Received RequestVote from candidate " + request.getCandidateId() +
                ": term=" + request.getTerm() +
                ", lastLogIndex=" + request.getLastLogIndex() +
                ", lastLogTerm=" + request.getLastLogTerm());
        if (node.getState() == NodeState.DEAD) {

            String errorMessage = "Node " + node.getPort() + " is DEAD and cannot process RequestVote.";
            System.err.println(errorMessage);
            responseObserver.onError(new IllegalStateException(errorMessage));
            return;
        }
        boolean voteGranted = false;

        if (request.getTerm() > node.getCurrentTerm()) {
            System.out.println("Updating term to " + request.getTerm() + " and becoming FOLLOWER.");
            node.setCurrentTerm(request.getTerm());
            node.setState(NodeState.FOLLOWER);
            node.setVotedFor(null);
        }

        if (request.getTerm() == node.getCurrentTerm() &&
                (node.getVotedFor() == null || node.getVotedFor().equals(request.getCandidateId())) &&
                node.isLogUpToDate(request.getLastLogIndex(), request.getLastLogTerm())) {
            voteGranted = true;
            node.setVotedFor(request.getCandidateId());
            node.resetElectionTimeout(() -> {
                node.getLogger().warning(node.getPort() + " election timeout triggered. Starting a new election...");
                node.startElection();
            });
        }

        RaftProto.RequestVoteResponse response = RaftProto.RequestVoteResponse.newBuilder()
                .setVoteGranted(voteGranted)
                .setTerm(node.getCurrentTerm())
                .build();


        node.getLogger().info( "Responding to candidate " + request.getCandidateId() + " for term "+node.getCurrentTerm()+": voteGranted=" + voteGranted);
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }



}
