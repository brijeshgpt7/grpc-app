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
 * gRPC Client demonstrating all 4 communication patterns.
 */
public class OrderManagementClient {

    private static final Logger logger = Logger.getLogger(OrderManagementClient.class.getName());

    public static void main(String[] args) throws InterruptedException {

        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("localhost", 50051)
                .usePlaintext()
                .build();

        OrderManagementGrpc.OrderManagementBlockingStub blockingStub =
                OrderManagementGrpc.newBlockingStub(channel);

        OrderManagementGrpc.OrderManagementStub asyncStub =
                OrderManagementGrpc.newStub(channel);

        // TEST 1: Unary RPC - addOrder
        logger.info("\n--- Unary RPC: addOrder ---");
        testAddOrder(blockingStub);

        // TEST 2: Unary RPC - getOrder
        logger.info("\n--- Unary RPC: getOrder ---");
        testGetOrder(blockingStub);

        // TEST 3: Server-Streaming RPC - searchOrders
        logger.info("\n--- Server-Streaming RPC: searchOrders ---");
        testSearchOrders(blockingStub);

        // TEST 4: Client-Streaming RPC - updateOrders
        logger.info("\n--- Client-Streaming RPC: updateOrders ---");
        testUpdateOrders(asyncStub);

        // TEST 5: Bidirectional-Streaming RPC - processOrders
        logger.info("\n--- Bidirectional-Streaming RPC: processOrders ---");
        testProcessOrders(asyncStub);

        channel.shutdown();
        logger.info("\n--- Client finished ---");
    }

    private static void testGetOrder(OrderManagementGrpc.OrderManagementBlockingStub stub) {
        StringValue orderId = StringValue.newBuilder().setValue("101").build();
        OrderManagementOuterClass.Order order = stub.getOrder(orderId);
        logger.info("Got order: " + order.getId() + " - " + order.getItemsList());
    }

    private static void testAddOrder(OrderManagementGrpc.OrderManagementBlockingStub stub) {
        OrderManagementOuterClass.Order order = OrderManagementOuterClass.Order.newBuilder()
                .setId("101")
                .addItems("iPhone XS")
                .addItems("Mac Book Pro")
                .setDescription("Client test order")
                .setPrice(2300)
                .setDestination("San Jose, CA")
                .build();

        StringValue response = stub.addOrder(order);
        logger.info("Added order with ID: " + response.getValue());
    }

    private static void testSearchOrders(OrderManagementGrpc.OrderManagementBlockingStub stub) {
        StringValue searchTerm = StringValue.newBuilder().setValue("Google").build();
        Iterator<OrderManagementOuterClass.Order> orderIterator = stub.searchOrders(searchTerm);

        while (orderIterator.hasNext()) {
            OrderManagementOuterClass.Order order = orderIterator.next();
            logger.info("Found order: " + order.getId() + " - " + order.getItemsList());
        }
    }

    private static void testUpdateOrders(OrderManagementGrpc.OrderManagementStub asyncStub)
            throws InterruptedException {

        CountDownLatch latch = new CountDownLatch(1);

        StreamObserver<StringValue> responseObserver = new StreamObserver<StringValue>() {
            @Override
            public void onNext(StringValue response) {
                logger.info("Server response: " + response.getValue());
            }

            @Override
            public void onError(Throwable t) {
                logger.severe("Error: " + t.getMessage());
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                logger.info("Server completed response");
                latch.countDown();
            }
        };

        StreamObserver<OrderManagementOuterClass.Order> requestObserver =
                asyncStub.updateOrders(responseObserver);

        requestObserver.onNext(buildOrder("101", "Updated iPhone", 2500, "San Jose, CA"));
        requestObserver.onNext(buildOrder("102", "Updated Pixel", 1200, "Mountain View, CA"));
        requestObserver.onNext(buildOrder("103", "Updated Watch", 500, "San Jose, CA"));
        requestObserver.onCompleted();

        latch.await(10, TimeUnit.SECONDS);
    }

    private static void testProcessOrders(OrderManagementGrpc.OrderManagementStub asyncStub)
            throws InterruptedException {

        CountDownLatch latch = new CountDownLatch(1);

        StreamObserver<OrderManagementOuterClass.CombinedShipment> responseObserver =
                new StreamObserver<OrderManagementOuterClass.CombinedShipment>() {
                    @Override
                    public void onNext(OrderManagementOuterClass.CombinedShipment shipment) {
                        logger.info("Received shipment: " + shipment.getId());
                        for (OrderManagementOuterClass.Order order : shipment.getOrdersListList()) {
                            logger.info("  - Order: " + order.getId() + " -> " + order.getDestination());
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        logger.severe("Error: " + t.getMessage());
                        latch.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        logger.info("Server completed all shipments");
                        latch.countDown();
                    }
                };

        StreamObserver<StringValue> requestObserver = asyncStub.processOrders(responseObserver);

        requestObserver.onNext(StringValue.newBuilder().setValue("102").build());
        requestObserver.onNext(StringValue.newBuilder().setValue("103").build());
        requestObserver.onNext(StringValue.newBuilder().setValue("104").build());
        requestObserver.onNext(StringValue.newBuilder().setValue("105").build());
        requestObserver.onNext(StringValue.newBuilder().setValue("106").build());
        requestObserver.onCompleted();

        latch.await(30, TimeUnit.SECONDS);
    }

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
