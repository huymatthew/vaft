package vaft.dashboard.impl;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import vaft.core.NodeRole;
import vaft.core.RaftState;
import vaft.dashboard.DashboardAdminServer;
import vaft.dashboard.JsonPacker;
import vaft.dashboard.NodeStatusSnapshot;
import vaft.election.ElectionService;
import vaft.protocol.ClientCommandResult;
import vaft.replication.RaftLogManager;
import vaft.replication.ReplicationService;
import vaft.state.StateMachine;
import vaft.transport.NetworkPartitionTable;

public class DashboardAdminServerImpl implements DashboardAdminServer {

    private final int port;
    private final int selfId;
    private final RaftState raftState;
    private final RaftLogManager logManager;
    private final StateMachine stateMachine;
    private final NetworkPartitionTable partitionTable;
    private final ReplicationService replicationService;
    private final ElectionService electionService;

    private HttpServer server;

    public DashboardAdminServerImpl(
            int selfId,
            int port,
            RaftState raftState,
            RaftLogManager logManager,
            StateMachine stateMachine,
            NetworkPartitionTable partitionTable,
            ReplicationService replicationService) {
        this(selfId, port, raftState, logManager, stateMachine, partitionTable, replicationService, null);
    }

    public DashboardAdminServerImpl(
            int selfId,
            int port,
            RaftState raftState,
            RaftLogManager logManager,
            StateMachine stateMachine,
            NetworkPartitionTable partitionTable,
            ReplicationService replicationService,
            ElectionService electionService) {
        this.selfId = selfId;
        this.port = port;
        this.raftState = raftState;
        this.logManager = logManager;
        this.stateMachine = stateMachine;
        this.partitionTable = partitionTable;
        this.replicationService = replicationService;
        this.electionService = electionService;
    }

    @Override
    public void start() {
        try {
            System.setProperty("sun.net.httpserver.nodelay", "true");
            server = HttpServer.create(new InetSocketAddress(port), 0);
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor()); // Tận dụng Virtual Threads của Java 21

            // 1. Lấy Snapshot Node Status
            server.createContext("/api/status", this::handleGetStatus);

            // 2. Lấy toàn bộ Logs
            server.createContext("/api/logs", this::handleGetLogs);

            // 3. Chaos Test: Isolate / Heal / Force Election Timeout
            server.createContext("/api/chaos/isolate", this::handleIsolate);
            server.createContext("/api/chaos/heal", this::handleHeal);
            server.createContext("/api/chaos/timeout", this::handleForceTimeout);

            // 4. Client Command
            server.createContext("/api/command", this::handleClientCommand);

            server.start();
            System.out.println("Dashboard Admin HTTP Server started on port " + port);
        } catch (IOException e) {
            System.err.println("Failed to start Dashboard Server: " + e.getMessage());
        }
    }

    private void handleGetStatus(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendResponse(exchange, 405, "Method Not Allowed");
            return;
        }

        NodeStatusSnapshot snapshot = raftState.withLock(() -> new NodeStatusSnapshot(
                String.valueOf(selfId),
                raftState.getRole(),
                raftState.getCurrentTerm(),
                String.valueOf(raftState.getVotedFor()),
                raftState.getLeaderId(),
                raftState.getCommitIndex(),
                logManager.getAllEntriesSnapshot(),
                stateMachine != null ? stateMachine.getSnapshotData() : null,
                partitionTable != null && partitionTable.isBlocked(selfId, -1) // Kiểm tra xem có bị cô lập không
        ));

        sendJsonResponse(exchange, 200, JsonPacker.toJson(snapshot));
    }

    private void handleGetLogs(HttpExchange exchange) throws IOException {
        sendJsonResponse(exchange, 200, JsonPacker.toJson(logManager.getAllEntriesSnapshot()));
    }

    private void handleIsolate(HttpExchange exchange) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendResponse(exchange, 405, "Method Not Allowed");
            return;
        }
        if (partitionTable != null) {
            partitionTable.isolateNode(selfId);
        }
        sendJsonResponse(exchange, 200, "{\"status\": \"ISOLATED\", \"nodeId\": " + selfId + "}");
    }

    private void handleHeal(HttpExchange exchange) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendResponse(exchange, 405, "Method Not Allowed");
            return;
        }
        if (partitionTable != null) {
            partitionTable.healNode(selfId);
        }
        sendJsonResponse(exchange, 200, "{\"status\": \"HEALED\", \"nodeId\": " + selfId + "}");
    }

    private void handleForceTimeout(HttpExchange exchange) throws IOException {
        if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJsonResponse(exchange, 204, "");
            return;
        }
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendResponse(exchange, 405, "Method Not Allowed");
            return;
        }
        if (electionService == null) {
            sendJsonResponse(exchange, 500, "{\"error\": \"ElectionService is not configured\"}");
            return;
        }
        electionService.onElectionTimeout();
        sendJsonResponse(exchange, 200, "{\"status\": \"TIMEOUT_TRIGGERED\", \"nodeId\": " + selfId + "}");
    }

    private void handleClientCommand(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        if (!"POST".equalsIgnoreCase(method) && !"GET".equalsIgnoreCase(method)) {
            sendResponse(exchange, 405, "Method Not Allowed");
            return;
        }
        if (partitionTable != null && partitionTable.isBlocked(selfId, -1)) {
            sendJsonResponse(exchange, 503, "{\"error\": \"Node is isolated and cannot process client commands.\"}");
            return;
        }

        String command;
        if ("POST".equalsIgnoreCase(method)) {
            command = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8).trim();
        } else {
            // Hỗ trợ HTTP GET cho Read Path nhanh: GET /api/command?cmd=GET+user:1 hoặc GET
            // /api/command?key=user:1
            String query = exchange.getRequestURI().getRawQuery();
            if (query != null && query.startsWith("cmd=")) {
                command = URLDecoder.decode(query.substring(4), StandardCharsets.UTF_8).trim();
            } else if (query != null && query.startsWith("key=")) {
                command = "GET " + URLDecoder.decode(query.substring(4), StandardCharsets.UTF_8).trim();
            } else {
                command = "KEYS";
            }
        }

        if (command.isEmpty()) {
            sendJsonResponse(exchange, 400, "{\"error\": \"Command must not be empty\"}");
            return;
        }

        try {
            ClientCommandResult result = replicationService.submitClientCommand(command)
                    .get(5, TimeUnit.SECONDS);
            sendJsonResponse(exchange, result.accepted() ? 200 : 400, JsonPacker.toJson(result));
        } catch (TimeoutException e) {
            sendJsonResponse(exchange, 504, "{\"accepted\":false,\"status\":\"TIMEOUT\",\"leaderId\":-1,\"logIndex\":-1,\"logTerm\":-1,\"stateMachineOutput\":null}");
        } catch (Exception e) {
            sendJsonResponse(exchange, 500, "{\"accepted\":false,\"status\":\"ERROR\",\"leaderId\":-1,\"logIndex\":-1,\"logTerm\":-1,\"stateMachineOutput\":null}");
        }
    }

    private void sendJsonResponse(HttpExchange exchange, int statusCode, String json) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        // Hỗ trợ CORS nếu giao diện UI chạy trên Vite/React cổng khác (e.g., 3000,
        // 5173)
        exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        sendResponse(exchange, statusCode, json);
    }

    private void sendResponse(HttpExchange exchange, int statusCode, String responseText) throws IOException {
        byte[] bytes = responseText.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    @Override
    public void close() {
        if (server != null) {
            server.stop(0);
        }
    }
}