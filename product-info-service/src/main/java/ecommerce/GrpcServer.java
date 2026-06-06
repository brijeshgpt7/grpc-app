package ecommerce;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.io.IOException;
import java.util.logging.Logger;

/**
 * Combined gRPC Server hosting multiple services.
 *
 * Services:
 *   - ProductInfo (Chapter 2) - Unary RPCs
 *   - OrderManagement (Chapter 3) - All 4 RPC patterns
 */
public class GrpcServer {

    private static final Logger logger = Logger.getLogger(GrpcServer.class.getName());
    private static final int PORT = 50051;

    private Server server;

    private void start() throws IOException {
        server = ServerBuilder.forPort(PORT)
                .addService(new ProductInfoImpl())      // Chapter 2: Unary
                .addService(new OrderManagementServiceImpl())  // Chapter 3: All patterns
                .build()
                .start();

        logger.info("===========================================");
        logger.info("  gRPC Server started on port " + PORT);
        logger.info("===========================================");
        logger.info("  Services:");
        logger.info("    - ProductInfo (Unary)");
        logger.info("    - OrderManagement (Unary, Server-Streaming,");
        logger.info("                       Client-Streaming, Bidirectional)");
        logger.info("===========================================");

        // Graceful shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("*** Shutting down gRPC server ***");
            GrpcServer.this.stop();
            logger.info("*** Server shut down ***");
        }));
    }

    private void stop() {
        if (server != null) {
            server.shutdown();
        }
    }

    private void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        final GrpcServer server = new GrpcServer();
        server.start();
        server.blockUntilShutdown();
    }
}
