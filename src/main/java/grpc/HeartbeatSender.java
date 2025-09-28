package grpc;
import java.util.ArrayList;
import java.util.List;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.CompletableFuture;

import raft.RaftProto;
import raftAlgorithm.Node;
import raftAlgorithm.NodeState;

public class HeartbeatSender {
    private final Node node;
    private final RaftClient raftClient;


    public void setHeartbeatInterval(int heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
        System.out.println("Node heartbeat interval was set to: " + heartbeatInterval + "ms");

    }

    private int heartbeatInterval = 150;
    private Timer timer;

    public HeartbeatSender(Node node, RaftClient raftClient) {
        this.node = node;
        this.raftClient = raftClient;
    }
    public void start() {
        if (timer != null) {
            timer.cancel();
        }

        System.out.println("Starting heartbeat sender...");
        timer = new Timer(true);
        timer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                if (node.getState() == NodeState.LEADER) {
                    sendHeartbeats();
                }
            }
        }, 0, heartbeatInterval);
    }
    public void stop() {
        if (timer != null) {
            System.out.println("Stopping heartbeat sender...");
            timer.cancel();
            timer = null;
        }
    }
    private void sendHeartbeats() {
        synchronized (node.getLog()) {
            if (node.isDelayChanged()|| !node.pendingDelayAcknowledgments.isEmpty()) {
                node.getLogger().info("Starting delay propagation. Pending acknowledgments: " + node.pendingDelayAcknowledgments);
            }
            List<CompletableFuture<Void>> futures = new ArrayList<>();

            for (String peer : node.getPeers()) {
                futures.add(CompletableFuture.runAsync(() -> {
                    RaftClient raftClient = new RaftClient(node);
                    int nextIndex = node.getNextIndex().getOrDefault(peer, 1);
                    int prevLogIndex = nextIndex - 1;

                    int prevLogTerm = (prevLogIndex >= 0 && prevLogIndex < node.getLog().size())
                        ? node.getLog().get(prevLogIndex).getTerm()
                        : 0;
                    if(prevLogTerm==0&&prevLogIndex > 0 && prevLogIndex == node.getLog().size()){
                        prevLogTerm=node.getLog().get(prevLogIndex-1).getTerm();
                    }

                    List<RaftProto.LogEntry> entries = new ArrayList<>();
                    if (nextIndex <= node.getLog().size()) {
                        entries = node.getLog().subList(nextIndex - 1, node.getLog().size());
                    }

                    RaftProto.AppendEntriesRequest.Builder requestBuilder = RaftProto.AppendEntriesRequest.newBuilder()
                            .setTerm(node.getCurrentTerm())
                            .setLeaderId(node.getPort())
                            .setPrevLogIndex(prevLogIndex)
                            .setPrevLogTerm(prevLogTerm)
                            .addAllEntries(entries)
                            .setLeaderCommit(node.getCommitIndex());

                    if (node.isDelayChanged() || node.pendingDelayAcknowledgments.contains(peer)) {
                        node.getLogger().info("Propagating delay to " + peer + ": " + node.getNewDelayInMs());
                        requestBuilder.setCommunicationDelay(node.getNewDelayInMs())
                                .setElectionTimeoutMin(node.getNewElectionTimeoutMin())
                                .setElectionTimeoutMax(node.getNewElectionTimeoutMax())
                                .setHeartbeatInterval(node.getNewHeartbeatInterval());
                    }

                    raftClient.sendAppendEntries(peer, requestBuilder.build());
                }));
            }

            // Wait for all updates to complete
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

            if (node.isDelayChanged() && node.pendingDelayAcknowledgments.isEmpty()) {
                node.applyUpdatedDelaysToLeader();
                node.setDelayChanged(0);
                node.getLogger().info("Leader completed delay propagation. Value: " + node.getNewDelayInMs());
            }
        }
    }

    public int getHeartbeatInterval() {return heartbeatInterval;
    }
}
