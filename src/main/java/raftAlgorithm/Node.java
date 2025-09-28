package raftAlgorithm;
import java.io.File;
import java.io.IOException;
import java.util.logging.Logger;
import java.util.logging.FileHandler;
import java.util.logging.ConsoleHandler;
import java.util.logging.SimpleFormatter;

import grpc.HeartbeatSender;
import grpc.RaftClient;
import raft.RaftProto;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * Represents a single Raft node and its state, supporting leader election, log replication,
 * and node lifecycle management.
 */
public class Node {
    private static final Logger logger = Logger.getLogger(Node.class.getName());

    private final StateMachine stateMachine;
    private String nodeId;
    private String ipAddress;
    private String port;
    private NodeState state;          // Current state (FOLLOWER, CANDIDATE, LEADER)
    private int currentTerm;          // Latest term known by the node
    private int voteCount;            // Number of votes received in the current election
    private String votedFor;          // Candidate ID this node voted for in the current term
    private List<RaftProto.LogEntry> log;
    private int expectedNodes;

    public int getCommitIndex() {
        return commitIndex;
    }
    boolean delay_was_changed=false;
    public Set<String> pendingDelayAcknowledgments = new HashSet<>();
    private int commitIndex;
    private String currentLeader;
    private int delayInMs;

    private int newDelayInMs;
    private HeartbeatSender heartbeatSender;
    private Timer electionTimeout;
    private int electionTimeoutMin = 300;
    private int newElectionTimeoutMin;
    private int electionTimeoutMax = 600;
    private int newElectionTimeoutMax;
    private int newHeartbeatInterval;
    private List<String> peers;       // List of peer node addresses
    public static Logger getLogger() {
        return logger;
    }
    private Map<String, Integer> nextIndex = new HashMap<>();
    private Map<String, Integer> matchIndex = new HashMap<>();

    // Getters and Setters
    public int getCurrentTerm() {return currentTerm;}
    public String getVotedFor() {return votedFor;}
    public void setVotedFor(String candidateId) {votedFor = candidateId;}
    public void setCurrentTerm(int term) {currentTerm = term;}
    public int getDelayInMs() {return delayInMs;}
    public List<RaftProto.LogEntry> getLog() { return log; }
    public NodeState getState() {return state;}
    public String getIpAddress() {
        return ipAddress;
    }
    public int getNewDelayInMs() {
        return newDelayInMs;
    }
    public int getExpectedNodes() {return expectedNodes;
    }
    public void setCommitIndex(int newCommitIndex) {this.commitIndex=newCommitIndex;
    }

    public int getElectionTimeoutMin() {
        return electionTimeoutMin;
    }
    public int getElectionTimeoutMax() {return electionTimeoutMax;
    }
    public int getHeartbeatInterval() {return heartbeatSender.getHeartbeatInterval();
    }
    public synchronized List<String> getPeers() {
        return new ArrayList<>(peers);
    }
    public int getNewElectionTimeoutMin() {
        return newElectionTimeoutMin;
    }

    public int getNewElectionTimeoutMax() {
        return newElectionTimeoutMax;
    }

    public int getNewHeartbeatInterval() {
        return newHeartbeatInterval;
    }


    /**
     * Default constructor.
     */
    public Node() {
        this.state = NodeState.FOLLOWER;
        this.peers = new ArrayList<>();
        this.currentTerm = 0;
        this.votedFor = null;
        this.log = new ArrayList<>();
        this.commitIndex = 0;
        this.delayInMs = 0;
        this.newDelayInMs=-1;
        this.stateMachine = new StateMachine();
        this.heartbeatSender = new HeartbeatSender(this, new RaftClient(this));
        resetElectionTimeout(this::startElection);
    }

    /**
     * Constructs a node with a specified ID.
     * @param port The port or ID for this node.
     */
    public Node(String id, String ip,String port) {
        this();
        this.nodeId=id;
        this.ipAddress=ip;
        this.port = port;
        setLogger();
    }
    public void setLogger() {
        try {
            File logDir = new File("logs");
            if (!logDir.exists()) {
                logDir.mkdir(); // Create the directory
            }
            // Set up console logging
            ConsoleHandler consoleHandler = new ConsoleHandler();
            consoleHandler.setFormatter(new SimpleFormatter());
            logger.addHandler(consoleHandler);

            // Set up file logging with a unique file for each node
            FileHandler fileHandler = new FileHandler("logs/raft-node-" + port + ".log", true);
            fileHandler.setFormatter(new SimpleFormatter());
            logger.addHandler(fileHandler);

            // Set log level
            logger.setUseParentHandlers(false); // Prevent double logging

            // Log startup information
            logger.info("Logger initialized for Node ID: " + nodeId + ", Port: " + port);

        } catch (IOException e) {
            e.printStackTrace();
        }
    }
    /**
     * Starts an election by incrementing term, transitioning to Candidate,
     * voting for itself, and requesting votes from peers.
     */
    public void startElection() {
        //check by total node count?
        if (this.getExpectedNodes()==1) {
            currentTerm++;
            System.out.println("Single-node cluster. Becoming the leader.");
            setState(NodeState.LEADER);
        }
        if (state == NodeState.LEADER) {
            if(logger!=null)logger.info(port + " is already the leader. No election needed.");
            return;
        }
        if (peers.isEmpty() && getExpectedNodes() > 1) {
            logger.warning("Node " + nodeId + " cannot start election: no peers available.");

        }
        System.out.println("Amount of peers: "+peers.size());
        setState(NodeState.CANDIDATE);
        currentTerm++;
        voteCount = 1; // Vote for self
        votedFor = port;
        System.out.println(port + " became CANDIDATE for term " + currentTerm);
        RaftProto.RequestVoteRequest request = RaftProto.RequestVoteRequest.newBuilder()
                .setTerm(currentTerm)
                .setCandidateId(port)
                .setLastLogIndex(log.isEmpty() ? -1 : log.size() - 1)
                .setLastLogTerm(log.isEmpty() ? 0 : log.get(log.size() - 1).getTerm())
                .build();


        logger.info("Current peers for RequestVote: " + peers);

        for (String peer : peers) {
            logger.info("Node " + nodeId + " sending RequestVote to " + peer);
            RaftClient raftClient = new RaftClient(this);
            raftClient.sendRequestVote(peer, request);
        }

        resetElectionTimeout(() -> {
            if (state == NodeState.CANDIDATE) {
                if(logger!=null)logger.warning(port + " election timeout expired. Starting a new election...");
                startElection();
            }
        });
    }
    public boolean join(String targetNodeIp, int targetNodePort) {
        String targetAddress = targetNodeIp + ":" + targetNodePort;
        String thisAddress = this.ipAddress + ":" + this.port;

        RaftClient raftClient = new RaftClient(this);

        try {
            this.getLogger().info("Sending join request to " + targetAddress + " from " + thisAddress);

            RaftProto.JoinRequest request = RaftProto.JoinRequest.newBuilder()
                    .setAddress(thisAddress)
                    .build();
            System.out.println("YYY" +targetAddress);

            RaftProto.JoinResponse response = raftClient.sendJoinRequest(targetAddress, request);

            if (response.getSuccess()) {
                List<String> updatedPeers = response.getPeersList();
                this.getLogger().info("Peers received from target node: " + updatedPeers);

                if (response.hasDelayInMs()) {
                    setDelayInMs(response.getDelayInMs());
                    setElectionTimeoutRange(response.getElectionTimeoutMin(), response.getElectionTimeoutMax());
                    setHeartbeatInterval(response.getHeartbeatInterval());
                    this.getLogger().info("Updated delay settings from target node: " +
                            "Delay=" + response.getDelayInMs() +
                            ", ElectionTimeoutMin=" + response.getElectionTimeoutMin() +
                            ", ElectionTimeoutMax=" + response.getElectionTimeoutMax() +
                            ", HeartbeatInterval=" + response.getHeartbeatInterval());
                }
                 updatePeers(updatedPeers);

                this.getLogger().info("Successfully joined the cluster. Updated peers: " + peers);
                return true;
            } else {
                this.getLogger().warning("Join request to " + targetAddress + " failed.");
            }
        } catch (Exception e) {
            this.getLogger().severe("Failed to join node " + targetAddress + ": " + e.getMessage());
        }

        return false;
    }

    public boolean isLogUpToDate(int candidateLastLogIndex, int candidateLastLogTerm) {
        if (log.isEmpty()) return true; // If the log is empty, the candidate is up-to-date.

        int lastLogIndex = log.size() - 1;
        int lastLogTerm = log.get(lastLogIndex).getTerm();

        // Compare terms first, then indices
        return candidateLastLogTerm > lastLogTerm ||
                (candidateLastLogTerm == lastLogTerm && candidateLastLogIndex >= lastLogIndex);
    }
    public void setHeartbeatInterval(int interval){
        heartbeatSender.setHeartbeatInterval(interval);
    }

    /**
     * Resets the election timeout timer with a new random duration.
     * @param onTimeout Callback to invoke when the timeout expires.
     */
    public void resetElectionTimeout(Runnable onTimeout) {
        if (electionTimeout != null) {
            electionTimeout.cancel();
        }
        int timeout = electionTimeoutMin + (int) (Math.random() * (electionTimeoutMax - electionTimeoutMin));
        electionTimeout = new Timer(true);
        electionTimeout.schedule(new TimerTask() {
            @Override
            public void run() {
                onTimeout.run();
            }
        }, timeout);
        System.out.println("Election timeout set to: " + timeout + "ms");
    }

    /**
     * Records a vote received from a peer.
     * @param peerAddress The address of the peer granting the vote.
     */
    public synchronized void recordVote(String peerAddress) {
        ++voteCount;
        System.out.println("Vote granted from: " + peerAddress);
        if (voteCount > (peers.size()+1) / 2) {
            setState(NodeState.LEADER);
            System.out.println(port + " has become LEADER for term " + currentTerm);
        }
    }
    private void advanceCommitIndex() {
        for (int i = log.size(); i > commitIndex; i--) {
            final int indexToCheck = i;
            long majority = (peers.size() + 1) / 2 + 1; // Majority including leader

            // Debug log for each peer
            peers.forEach(peer -> {
                int peerMatchIndex = matchIndex.getOrDefault(peer, 0);
                System.out.println("Peer: " + peer + ", matchIndex: " + peerMatchIndex + ", indexToCheck: " + indexToCheck);
            });

            long replicatedCount = peers.stream()
                    .filter(peer -> matchIndex.getOrDefault(peer, 0) >= indexToCheck)
                    .count();

            // Include the leader itself
            replicatedCount += 1;
            System.out.println("Replicated count: " + replicatedCount + ", required: " + majority);


            if (replicatedCount >= majority && log.get(indexToCheck - 1).getTerm() == currentTerm) {
                // apply command to the state machine
                RaftProto.LogEntry entry = log.get(indexToCheck - 1);
                System.out.println("Applying command to state machine: " + entry.getCommand());
                stateMachine.applyCommand(entry.getCommand());
                //increment commitIndex
                commitIndex = indexToCheck;
                System.out.println("Leader advanced commitIndex to: " + commitIndex);
                this.verifyLogConsistency();

                this.printNodeState();
                break;
            }
        }
    }
    public synchronized void verifyLogConsistency() {
        for (int i = 0; i < log.size(); i++) {
            RaftProto.LogEntry entry = log.get(i);
            if (entry.getIndex() != i) {
                System.err.println("Log inconsistency at index: " + i);
            }
        }
    }

    public StateMachine getStateMachine() {return stateMachine;
    }

    public Map<String, Object> getStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("time", this.getCurrentTimestamp());
        status.put("port", port);
        status.put("state", state.toString());
        status.put("currentLeader", currentLeader != null ? currentLeader : "None");
        status.put("currentTerm", currentTerm);
        status.put("commitIndex", commitIndex);

        // Add log entries
        List<String> logEntries = new ArrayList<>();
        for (int i = 0; i < log.size(); i++) {
            RaftProto.LogEntry entry = log.get(i);
            logEntries.add(String.format("Index=%d, Term=%d, Command=%s", i, entry.getTerm(), entry.getCommand()));
        }
        status.put("logEntries", logEntries);
        Map<String, String> sortedStateMachine = new TreeMap<>(stateMachine.getAllState());
        status.put("stateMachineRecords", sortedStateMachine);

        return status;
    }

    /**
     * prints important info for state tracking
     */
    public void printNodeState() {

        System.out.println("-------- [" + getCurrentTimestamp() + "] --------");
        System.out.println("Node State:"+"\nPort: " + port+", State: " + state);
        System.out.println("Current Leader: " + (currentLeader != null ? currentLeader : "None")+", Current Term: " + currentTerm);
        System.out.println("Commit Index: " + commitIndex);
        System.out.println("Log Entries:");
        for (int i = 0; i < log.size(); i++) {
            RaftProto.LogEntry entry = log.get(i);
            System.out.println("Index: " + i + ", Term: " + entry.getTerm() + ", Command: " + entry.getCommand());
        }
        System.out.println("State Machine Records (Sorted):");
        stateMachine.getAllState().entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry ->
                        System.out.println("Key: " + entry.getKey() + ", Value: " + entry.getValue())
                );

        System.out.println("--------");
    }


    /**
     * @param follower
     * @param response
     * @param sentIndex
     * Conflict resolution and reattempt logic based on AppendEntries response
     */
    public void handleAppendEntriesResponse(String follower, RaftProto.AppendEntriesResponse response, int sentIndex) {
        if (response.getSuccess()) {
            if(sentIndex==0)System.out.println("Follower " + follower+" received heartbeat.");
            else{System.out.println("Successful response from " + follower+", sent index: "+sentIndex);}
            matchIndex.put(follower, sentIndex);
            nextIndex.put(follower, sentIndex + 1);
            advanceCommitIndex();
        } else {
            logger.info("Decrementing nextIndex for follower " + follower);
            int currentNextIndex = nextIndex.getOrDefault(follower, 1);
            nextIndex.put(follower, Math.max(1, currentNextIndex - 1));
        }
    }


    public void setElectionTimeoutRange(int min, int max) {
        this.electionTimeoutMin = min;
        this.electionTimeoutMax = max;
        System.out.println("Node " + port + " election timeout range set to: " + min + "-" + max + "ms");
    }
    public void applyDelay() {
        if (delayInMs > 0) {
            try {
                if(logger!=null)logger.info("[" + getCurrentTimestamp() + "] Applying delay of " + delayInMs + "ms for node " + port);
                Thread.sleep(delayInMs);
                System.out.println("[" + getCurrentTimestamp() + "] Delay of " + delayInMs + "ms applied for node " + port);
            } catch (InterruptedException e) {
                System.err.println("[" + getCurrentTimestamp() + "] Delay interrupted for node " + port);
                Thread.currentThread().interrupt();
            }
        }
    }
    public void setDelayInMs(int delay) {
        this.delayInMs = delay;
        if(logger!=null)logger.info("Node " + port + " delay set to: " + delay + "ms");
    }
    public String getCurrentLeader() {return currentLeader;}
    public String getPort() {return port;}
  //  public List<String> getPeers() {return peers;}
    public void setPeers(List<String> peers) {this.peers = peers;}
    public void setExpectedNodes(int numNodes) {
        this.expectedNodes = numNodes;
        logger.info("Expected nodes in the cluster: " + numNodes);
    }

    public String getCurrentTimestamp() {
        return LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"));
    }
    public void setState(NodeState state) {
        if (this.state == NodeState.LEADER && state != NodeState.LEADER) {
            heartbeatSender.stop();
        }
        this.state = state;

        if (state == NodeState.LEADER) {
            if(logger!=null)logger.info("Node "+port+" transitioned to LEADER state");
            currentLeader = this.nodeId;
            nextIndex.clear();
            matchIndex.clear();

            if (peers == null || peers.isEmpty()) {
                if(logger!=null)logger.severe("Error: No peers set for the node. Heartbeats cannot be sent.");
                return;
            }
            for (String peer : peers) {
                nextIndex.put(peer, log.size()+1);
                matchIndex.put(peer, 0);
            }
            heartbeatSender.start();
        }
    }

    public String getNodeId() {return nodeId;
    }

    public void setCurrentLeader(String leaderId) {currentLeader=leaderId;
        if(logger!=null)logger.info(nodeId + " recognizes " + leaderId + " as leader.");
    }
    public void killNode() {
        if (heartbeatSender != null) {
            heartbeatSender.stop();
        }
        if (electionTimeout != null) {
            electionTimeout.cancel();
        }
        if(logger!=null)logger.info("Node " + this.getPort() + " has been killed.");
        setState(NodeState.DEAD);
    }
    public void reviveNode() {


        if (!peers.isEmpty()) {
            String targetNode = peers.get(0);
            getLogger().info("Reviving node. Attempting to rejoin via: " + targetNode);

            RaftClient raftClient = new RaftClient(this);

            try {
                // Send join request
                RaftProto.JoinRequest request = RaftProto.JoinRequest.newBuilder()
                        .setAddress(ipAddress + ":" + port)
                        .build();

                RaftProto.JoinResponse response = raftClient.sendJoinRequest(targetNode, request);

                if (response.getSuccess()) {
                    updatePeers(response.getPeersList());
                   // getLogger().info("Revived node successfully joined the cluster. Updated peers: " + peers);

                    // Update delay settings if provided
                    if (response.hasDelayInMs()) {
                        setDelayInMs(response.getDelayInMs());
                        setElectionTimeoutRange(response.getElectionTimeoutMin(), response.getElectionTimeoutMax());
                        setHeartbeatInterval(response.getHeartbeatInterval());
                        getLogger().info("Updated delay settings after revival: " +
                                "Delay=" + response.getDelayInMs() +
                                ", ElectionTimeoutMin=" + response.getElectionTimeoutMin() +
                                ", ElectionTimeoutMax=" + response.getElectionTimeoutMax() +
                                ", HeartbeatInterval=" + response.getHeartbeatInterval());
                    }
                    setState(NodeState.FOLLOWER);
                    resetElectionTimeout(this::startElection);
                    getLogger().info("Revived node successfully joined the cluster. Updated peers: " + peers);

                } else {
                    getLogger().warning("Failed to rejoin the cluster after revival.");
                }
            } catch (Exception e) {
                getLogger().severe("Error while attempting to rejoin the cluster after revival: " + e.getMessage());
            }
        } else {
            getLogger().warning("No known peers to rejoin after revival. Node is isolated.");
        }
    }

    public Map<String, Integer> getNextIndex() {
        return nextIndex;
    }
    //log replicaion test
    public synchronized void addLogEntry(String command) {
        if (state != NodeState.LEADER) {
            if(logger!=null)logger.warning("Only the leader can add log entries.");
            return;
        }
        RaftProto.LogEntry entry = RaftProto.LogEntry.newBuilder()
                .setIndex(log.size())
                .setTerm(currentTerm)
                .setCommand(command)
                .build();
        log.add(entry);

        if(logger!=null)logger.info("Leader " + nodeId + " added log entry: " + entry);
        this.verifyLogConsistency();
        this.printNodeState();
        if (this.getExpectedNodes()==1) advanceCommitIndex();
    }
    public boolean isDelayChanged() {return delay_was_changed;
    }
    public synchronized void addPeer(String address) {
        if (!peers.contains(address)) {
            peers.add(address);
            logger.info("Added new peer: " + address);
        }
    }

    public synchronized void updatePeers(List<String> updatedPeers) {
        Set<String> uniquePeers = new HashSet<>(peers);
        uniquePeers.addAll(updatedPeers);

        peers.clear();
        peers.addAll(uniquePeers);

        logger.info("Updated peers list: " + peers);
    }
    public void setAllDelays(int delay, int adjustedElectionMin, int adjustedElectionMax, int adjustedHeartbeatInterval) {
        delay_was_changed=true;
        this.newDelayInMs=delay;
        this.newElectionTimeoutMin=adjustedElectionMin;
        this.newElectionTimeoutMax=adjustedElectionMax;
        this.newHeartbeatInterval=adjustedHeartbeatInterval;
        this.pendingDelayAcknowledgments.clear();
        this.pendingDelayAcknowledgments.addAll(this.getPeers());

        System.out.println("Delay is changed: "+this.isDelayChanged()+". Value is: "+this.newDelayInMs);
    }
    public void applyUpdatedDelaysToLeader(){
        System.out.println("["+this.getCurrentTimestamp()+"] leader applied delays!");
        this.delayInMs=newDelayInMs;
        this.electionTimeoutMax=newElectionTimeoutMax;
        this.electionTimeoutMin=newElectionTimeoutMin;
        this.heartbeatSender.setHeartbeatInterval(newHeartbeatInterval);

    }
    public void setDelayChanged(int i) {
        if(i==0)delay_was_changed=false;
        else delay_was_changed=true;
    }
}
