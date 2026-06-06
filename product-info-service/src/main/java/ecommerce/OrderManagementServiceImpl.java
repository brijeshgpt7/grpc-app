package ecommerce;

import com.google.protobuf.StringValue;
import io.grpc.stub.StreamObserver;

import java.util.HashMap;
import java.util.Map;

public class OrderManagementServiceImpl extends OrderManagementGrpc.OrderManagementImplBase {

    // In-memory storage for orders
    private final Map<String, OrderManagementOuterClass.Order> orderMap = new HashMap<>();

    // Constructor - initialize with test data
    public OrderManagementServiceImpl() {
        // Test Order 1
        OrderManagementOuterClass.Order order1 = OrderManagementOuterClass.Order.newBuilder()
                .setId("102")
                .addItems("Google Pixel 3A")
                .addItems("Mac Book Pro")
                .setDescription("Electronics order")
                .setPrice(1800)
                .setDestination("Mountain View, CA")
                .build();

        // Test Order 2
        OrderManagementOuterClass.Order order2 = OrderManagementOuterClass.Order.newBuilder()
                .setId("103")
                .addItems("Apple Watch S4")
                .setDescription("Watch order")
                .setPrice(400)
                .setDestination("San Jose, CA")
                .build();

        // Test Order 3
        OrderManagementOuterClass.Order order3 = OrderManagementOuterClass.Order.newBuilder()
                .setId("104")
                .addItems("Google Home Mini")
                .addItems("Google Nest Hub")
                .setDescription("Smart home order")
                .setPrice(400)
                .setDestination("Mountain View, CA")
                .build();

        // Test Order 4
        OrderManagementOuterClass.Order order4 = OrderManagementOuterClass.Order.newBuilder()
                .setId("105")
                .addItems("Amazon Echo")
                .setDescription("Voice assistant")
                .setPrice(30)
                .setDestination("San Jose, CA")
                .build();

        // Test Order 5
        OrderManagementOuterClass.Order order5 = OrderManagementOuterClass.Order.newBuilder()
                .setId("106")
                .addItems("Amazon Echo")
                .addItems("Apple iPhone XS")
                .setDescription("Mixed order")
                .setPrice(300)
                .setDestination("Mountain View, CA")
                .build();

        // Add to map
        orderMap.put(order1.getId(), order1);
        orderMap.put(order2.getId(), order2);
        orderMap.put(order3.getId(), order3);
        orderMap.put(order4.getId(), order4);
        orderMap.put(order5.getId(), order5);

        System.out.println("OrderManagementServiceImpl initialized with " + orderMap.size() + " test orders");
    }

    // Unary RPC: Client sends one request, server sends one response
    @Override
    public void getOrder(StringValue request,
                         StreamObserver<OrderManagementOuterClass.Order> responseObserver) {
        String orderId = request.getValue();
        OrderManagementOuterClass.Order order = orderMap.get(orderId);

        if (order != null) {
            responseObserver.onNext(order);
            responseObserver.onCompleted();
        } else {
            responseObserver.onError(
                io.grpc.Status.NOT_FOUND
                    .withDescription("Order not found: " + orderId)
                    .asException()
            );
        }
    }

    // Unary RPC: Client sends one Order, server sends back the ID
    @Override
    public void addOrder(OrderManagementOuterClass.Order request,
                         StreamObserver<StringValue> responseObserver) {
        String orderId = request.getId();
        orderMap.put(orderId, request);

        responseObserver.onNext(StringValue.newBuilder().setValue(orderId).build());
        responseObserver.onCompleted();
    }

    // Server-Streaming RPC: Client sends ONE request, server sends MULTIPLE responses
    @Override
    public void searchOrders(StringValue request,
                             StreamObserver<OrderManagementOuterClass.Order> responseObserver) {
        String searchTerm = request.getValue();

        for (Map.Entry<String, OrderManagementOuterClass.Order> entry : orderMap.entrySet()) {
            OrderManagementOuterClass.Order order = entry.getValue();
            for (String item : order.getItemsList()) {
                if (item.contains(searchTerm)) {
                    responseObserver.onNext(order);
                    break;
                }
            }
        }

            responseObserver.onCompleted();
    }

    // Client-Streaming RPC: Client sends MULTIPLE orders, server sends ONE response
    @Override
    public StreamObserver<OrderManagementOuterClass.Order> updateOrders(
            StreamObserver<StringValue> responseObserver) {

        return new StreamObserver<OrderManagementOuterClass.Order>() {

            StringBuilder updatedIds = new StringBuilder("Updated orders: ");

            @Override
            public void onNext(OrderManagementOuterClass.Order order) {
                orderMap.put(order.getId(), order);
                updatedIds.append(order.getId()).append(", ");
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("updateOrders error: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                responseObserver.onNext(StringValue.newBuilder().setValue(updatedIds.toString()).build());
                responseObserver.onCompleted();
            }
        };
    }

    // Bidirectional-Streaming RPC: Both client and server send multiple messages
    @Override
    public StreamObserver<StringValue> processOrders(
            StreamObserver<OrderManagementOuterClass.CombinedShipment> responseObserver) {

        return new StreamObserver<StringValue>() {

            Map<String, OrderManagementOuterClass.CombinedShipment> shipmentMap = new HashMap<>();
            int batchCount = 0;
            final int BATCH_SIZE = 3;

            @Override
            public void onNext(StringValue orderIdValue) {
                String orderId = orderIdValue.getValue();
                OrderManagementOuterClass.Order order = orderMap.get(orderId);

                if (order == null) {
                    System.out.println("Order not found: " + orderId);
                    return;
                }

                String destination = order.getDestination();
                OrderManagementOuterClass.CombinedShipment existingShipment = shipmentMap.get(destination);

                if (existingShipment != null) {
                    shipmentMap.put(destination, existingShipment.toBuilder().addOrdersList(order).build());
                } else {
                    shipmentMap.put(destination, OrderManagementOuterClass.CombinedShipment.newBuilder()
                            .setId("SHIP-" + destination.hashCode())
                            .setStatus("Processing")
                            .addOrdersList(order)
                            .build());
                }

                batchCount++;
                if (batchCount >= BATCH_SIZE) {
                    for (OrderManagementOuterClass.CombinedShipment shipment : shipmentMap.values()) {
                        responseObserver.onNext(shipment);
                    }
                    shipmentMap.clear();
                    batchCount = 0;
                }
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("processOrders error: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                for (OrderManagementOuterClass.CombinedShipment shipment : shipmentMap.values()) {
                    responseObserver.onNext(shipment);
                }
                responseObserver.onCompleted();
            }
        };
    }
}
