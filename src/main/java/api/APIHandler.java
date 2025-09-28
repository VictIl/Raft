package api;
import io.javalin.Javalin;
import raftAlgorithm.Node;
import raftAlgorithm.NodeState;
import java.util.Map;

public class APIHandler {
    private final Node node;
    private final Javalin app;

    public APIHandler(Node node, int port) {
        this.node = node;
        this.app = Javalin.create()
                .start(port);
        initializeRoutes();
    }

    private void initializeRoutes() {
        //DELAY

        //set delay that auto calculates timeouts
        app.post("/setDelay", ctx -> {
            int delay = Integer.parseInt(ctx.queryParam("delay"));

            int adjustedHeartbeatInterval = delay + 1000; // Ensure heartbeat is slightly larger than delay
            int adjustedElectionMin = adjustedHeartbeatInterval * 2;
            int adjustedElectionMax = adjustedHeartbeatInterval * 4;

            if (node.getState() == NodeState.LEADER) {
                node.setAllDelays(delay,adjustedElectionMin,adjustedElectionMax,adjustedHeartbeatInterval);

            } else{
                String currentLeader = node.getCurrentLeader();
                if (currentLeader != null) {
                    int leaderRestPort = Integer.parseInt(currentLeader) + 1000;
                    ctx.status(307).header("Location", "http://localhost:" + leaderRestPort + "/setVariable?key=" + delay);
                    ctx.redirect("http://" + node.getCurrentLeader() + "/" + delay);
                    return;
                }
            }
            ctx.result("Delay set to " + delay + "ms. Election timeout: " +
                    adjustedElectionMin + "-" + adjustedElectionMax + "ms, Heartbeat interval: " +
                    adjustedHeartbeatInterval + "ms.");
        });


        //separate set delay with parameters of other delays
        app.post("/setCommunicationDelay", ctx -> {
            int delay = Integer.parseInt(ctx.formParam("delay"));
            node.setDelayInMs(delay);
            ctx.result("Communication delay set to: " + delay + "ms.");
        });

        app.post("/setElectionTimeout", ctx -> {
            int minTimeout = Integer.parseInt(ctx.formParam("min"));
            int maxTimeout = Integer.parseInt(ctx.formParam("max"));
            node.setElectionTimeoutRange(minTimeout, maxTimeout);
            ctx.result("Election timeout range set to: " + minTimeout + "-" + maxTimeout + "ms.");
        });

        app.post("/setHeartbeatInterval", ctx -> {
            int interval = Integer.parseInt(ctx.formParam("interval"));
            node.setHeartbeatInterval(interval);
            ctx.result("Heartbeat interval set to: " + interval + "ms.");
        });

        app.post("/resetAllDelays", ctx -> {
            int delay = 0;
            int adjustedHeartbeatInterval = 150;
            int adjustedElectionMin = 300;
            int adjustedElectionMax = 600;


            if (node.getState() == NodeState.LEADER) {
                node.setAllDelays(delay,adjustedElectionMin,adjustedElectionMax,adjustedHeartbeatInterval);
                node.setDelayChanged(1);
            }else{
                //redirect
            }

            ctx.result("All delays reset to default.");
        });
        app.post("/removeDelay", ctx -> {
            node.setDelayInMs(0);
            ctx.result("Removed delay for all communications.");
        });
        //log node state
        app.get("/getStatus", ctx -> {
            ctx.json(node.getStatus());
        });
        //VARIABLES
        // adding variable to log, if node is a follower it redirects command to leader
        app.post("/setVariable", ctx -> {
            String key = ctx.queryParam("key");
            String value = ctx.queryParam("value");

            if (node.getState() == NodeState.LEADER) {
                String command = key + "=" + value;
                node.addLogEntry(command);
                ctx.result("Command propagated: " + command);
            } else {
                String currentLeader = node.getCurrentLeader();
                if (currentLeader != null) {
                    int leaderRestPort = Integer.parseInt(currentLeader) + 1000;
                    ctx.status(307).header("Location", "http://localhost:" + leaderRestPort + "/setVariable?key=" + key + "&value=" + value);
                    System.out.println("http://localhost:" + leaderRestPort + "/setVariable?key=" + key + "&value=" + value);
                    ctx.result("Redirecting to leader at http://localhost:" + leaderRestPort);
                } else {
                    ctx.status(503).result("No leader available at the moment. Try again later.");
                }
            }
        });
        //get variable's value from state machine
        app.get("/getVariable", ctx -> {
            String key = ctx.queryParam("key");
            String value = node.getStateMachine().getState(key);
            if(value!=null){
                ctx.result("Value for key '" + key + "': " + value);
            }else{
                ctx.result("No such key found.");
            }

        });
        //get all values from state machine
        app.get("/getResults", ctx -> {
            Map<String, String> allState = node.getStateMachine().getAllState();

            if (allState.isEmpty()) {
                ctx.result("State machine is empty.");
            } else {
                ctx.json(allState);
            }
        });

        app.post("/join/{other_node_ip}/{other_node_port}", ctx -> {
            String otherNodeIp = ctx.pathParam("other_node_ip");
            int otherNodePort = Integer.parseInt(ctx.pathParam("other_node_port"));

            System.out.println("Joining node at: " + otherNodeIp + ":" + otherNodePort);

            boolean success = node.join(otherNodeIp, otherNodePort);
            if (success) {
                ctx.result("Successfully joined node: " + otherNodeIp + ":" + otherNodePort);
            } else {
                ctx.status(500).result("Failed to join node: " + otherNodeIp + ":" + otherNodePort);
            }
        });

        app.post("/leave", ctx -> {
            try {
                node.killNode();
                ctx.result("Node " + node.getPort() + " left.");
            } catch (Exception e) {
                ctx.status(500).result("Failed to kill the node: " + e.getMessage());
            }
        });
        //crashes node
        app.post("/kill", ctx -> {
            try {
                node.killNode();
                ctx.result("Node " + node.getPort() + " has been killed (communication disabled).");
            } catch (Exception e) {
                ctx.status(500).result("Failed to kill the node: " + e.getMessage());
            }
        });
        //brings back node that was sleeping
        app.post("/revive", ctx -> {
            if(node.getState()==NodeState.DEAD){
               node.reviveNode();
                ctx.result("Node " + node.getPort() + " has been revived.");
            }
            ctx.result("Node revived (communication restored).");
        });
    }

    public void stop() {
        app.stop();
    }
}
