package ecommerce;

import com.google.protobuf.StringValue;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.util.Iterator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Combined gRPC Client for both services:
 *   - ProductInfo (Chapter 2)
 *   - OrderManagement (Chapter 3)
 */
public class GrpcClient {

    private static final Logger logger = Logger.getLogger(GrpcClient.class.getName());
    private static final String HOST = "localhost";
    private static final int PORT = 50051;

    public static void main(String[] args) throws InterruptedException {

        logger.info("===========================================");
        logger.info("  gRPC Client connecting to " + HOST + ":" + PORT);
        logger.info("===========================================");

        // Create channel (shared by all stubs)
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress(HOST, PORT)
                .usePlaintext()
                .build();

        try {
            // ========================================
            // CHAPTER 2: ProductInfo Service (Unary)
            // ========================================
            logger.info("\n========== CHAPTER 2: ProductInfo ==========\n");
            logger.info("\n============================================\n");
            testProductInfoService(channel);

            // ========================================
            // CHAPTER 3: OrderManagement Service (All 4 patterns)
            // ========================================
            logger.info("\n========== CHAPTER 3: OrderManagement ==========\n");
            testOrderManagementService(channel);

        } finally {
            channel.shutdown();
            logger.info("\n--- Client finished ---");
        }
    }

    // ================================================================
    // CHAPTER 2: ProductInfo Tests
    // ================================================================
    private static void testProductInfoService(ManagedChannel channel) {
        ProductInfoGrpc.ProductInfoBlockingStub stub =
                ProductInfoGrpc.newBlockingStub(channel);

        // Test addProduct
        logger.info("--- addProduct (Unary) ---");
        ProductInfoOuterClass.ProductID productId = stub.addProduct(
                ProductInfoOuterClass.Product.newBuilder()
                        .setName("Samsung S10")
                        .setDescription("Samsung Galaxy S10")
                        .setPrice(700.0f)
                        .build()
        );
        logger.info("Added product with ID: " + productId.getValue());

        // Test getProduct
        logger.info("\n--- getProduct (Unary) ---");
        ProductInfoOuterClass.Product product = stub.getProduct(productId);
        logger.info("Got product: " + product.getName() + " - $" + product.getPrice());
    }

    // ================================================================
    // CHAPTER 3: OrderManagement Tests
    // ================================================================
    private static void testOrderManagementService(ManagedChannel channel)
            throws InterruptedException {

        // Two types of stubs
        OrderManagementGrpc.OrderManagementBlockingStub blockingStub =
                OrderManagementGrpc.newBlockingStub(channel);
        OrderManagementGrpc.OrderManagementStub asyncStub =
                OrderManagementGrpc.newStub(channel);

        // Test 1: addOrder (Unary)
        logger.info("--- addOrder (Unary) ---");
        StringValue orderId = blockingStub.addOrder(
                OrderManagementOuterClass.Order.newBuilder()
                        .setId("101")
                        .addItems("iPhone XS")
                        .addItems("Mac Book Pro")
                        .setPrice(2300)
                        .setDestination("San Jose, CA")
                        .build()
        );
        logger.info("Added order: " + orderId.getValue());

        // Test 2: getOrder (Unary)
        logger.info("\n--- getOrder (Unary) ---");
        OrderManagementOuterClass.Order order = blockingStub.getOrder(
                StringValue.newBuilder().setValue("101").build()
        );
        logger.info("Got order: " + order.getId() + " -> " + order.getItemsList());

        // Test 3: searchOrders (Server-Streaming)
        logger.info("\n--- searchOrders (Server-Streaming) ---");
        Iterator<OrderManagementOuterClass.Order> results = blockingStub.searchOrders(
                StringValue.newBuilder().setValue("Google").build()
        );
        while (results.hasNext()) {
            OrderManagementOuterClass.Order o = results.next();
            logger.info("Found: " + o.getId() + " -> " + o.getItemsList());
        }

        // Test 4: updateOrders (Client-Streaming)
        logger.info("\n--- updateOrders (Client-Streaming) ---");
        testUpdateOrders(asyncStub);

        // Test 5: processOrders (Bidirectional)
        logger.info("\n--- processOrders (Bidirectional) ---");
        testProcessOrders(asyncStub);
    }

    // ================================================================
    // Client-Streaming: updateOrders
    // ================================================================
    private static void testUpdateOrders(OrderManagementGrpc.OrderManagementStub asyncStub)
            throws InterruptedException {

        CountDownLatch latch = new CountDownLatch(1);

        // Response handler (server sends ONE response)
        StreamObserver<StringValue> responseObserver = new StreamObserver<>() {
            @Override
            public void onNext(StringValue value) {
                logger.info("Server response: " + value.getValue());
            }

            @Override
            public void onError(Throwable t) {
                logger.severe("Error: " + t.getMessage());
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                latch.countDown();
            }
        };

        // Send multiple orders
        StreamObserver<OrderManagementOuterClass.Order> requestObserver =
                asyncStub.updateOrders(responseObserver);

        requestObserver.onNext(buildOrder("101", "Updated iPhone", 2500, "San Jose, CA"));
        requestObserver.onNext(buildOrder("102", "Updated Pixel", 1200, "Mountain View, CA"));
        requestObserver.onCompleted();

        latch.await(10, TimeUnit.SECONDS);
    }

    // ================================================================
    // Bidirectional: processOrders
    // ================================================================
    private static void testProcessOrders(OrderManagementGrpc.OrderManagementStub asyncStub)
            throws InterruptedException {

        CountDownLatch latch = new CountDownLatch(1);

        // Response handler (server sends MULTIPLE responses)
        StreamObserver<OrderManagementOuterClass.CombinedShipment> responseObserver =
                new StreamObserver<>() {
                    @Override
                    public void onNext(OrderManagementOuterClass.CombinedShipment shipment) {
                        logger.info("Shipment: " + shipment.getId());
                        shipment.getOrdersListList().forEach(o ->
                                logger.info("  - " + o.getId() + " -> " + o.getDestination())
                        );
                    }

                    @Override
                    public void onError(Throwable t) {
                        logger.severe("Error: " + t.getMessage());
                        latch.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        logger.info("All shipments received");
                        latch.countDown();
                    }
                };

        // Send multiple order IDs
        StreamObserver<StringValue> requestObserver = asyncStub.processOrders(responseObserver);

        requestObserver.onNext(StringValue.newBuilder().setValue("102").build());
        requestObserver.onNext(StringValue.newBuilder().setValue("103").build());
        requestObserver.onNext(StringValue.newBuilder().setValue("104").build());
        requestObserver.onCompleted();

        latch.await(30, TimeUnit.SECONDS);
    }

    // ================================================================
    // Helper
    // ================================================================
    private static OrderManagementOuterClass.Order buildOrder(
            String id, String item, float price, String destination) {
        return OrderManagementOuterClass.Order.newBuilder()
                .setId(id)
                .addItems(item)
                .setPrice(price)
                .setDestination(destination)
                .build();
    }
}
