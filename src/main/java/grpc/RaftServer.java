package grpc;

import api.APIHandler;
import io.grpc.Server;
import io.grpc.ServerBuilder;
//import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import raftAlgorithm.Node;

import java.net.InetSocketAddress;

public class RaftServer {
    public Server getServer() {
        return server;
    }

    private final Server server;

    public RaftServer(int port, Node node) throws Exception {
        server = ServerBuilder.forPort(port)
                .addService(new RaftServiceImpl(node))
                .build()
                .start();
//        server = NettyServerBuilder
//                .forAddress(new InetSocketAddress("0.0.0.0", port))
//                .addService(new RaftServiceImpl(node))
//                .build()
//                .start();
        System.out.println("Server started on port " + port);
    }

    public void stop() {
        if (server != null) {
            server.shutdown();
        }
    }
    public void awaitTermination() throws InterruptedException {
        server.awaitTermination();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            System.out.println("Usage: java RaftServer <nodeId> <ipAddress> <port> <numNodes> [delayInMs]");
            return;
        }

        String nodeId = args[0];
        String ipAddress = args[1];
        int port = Integer.parseInt(args[2]);
        int numNodes = Integer.parseInt(args[3]);

        int delayInMs = args.length >= 5 ? Integer.parseInt(args[4]) : 0;

        Node node = new Node(nodeId, ipAddress, String.valueOf(port));
        node.setExpectedNodes(numNodes);

        if (delayInMs > 0) {
            node.setDelayInMs(delayInMs);
            int adjustedHeartbeatInterval = delayInMs + 1000;
            int adjustedElectionMin = adjustedHeartbeatInterval * 2;
            int adjustedElectionMax = adjustedHeartbeatInterval * 4;
            node.setHeartbeatInterval(adjustedHeartbeatInterval);
            node.setElectionTimeoutRange(adjustedElectionMin,adjustedElectionMax);
        }
        RaftServer raftServer = new RaftServer(port, node);

        System.out.println("Raft node started on port: " + port);
        APIHandler apiHandler = new APIHandler(node, port + 1000);

        Runtime.getRuntime().addShutdownHook(new Thread(raftServer::stop));
        raftServer.server.awaitTermination();
    }

}
