
package order_service.service;

import lombok.RequiredArgsConstructor;
import order_service.entity.Order;
import order_service.kafka.event.OrderCreatedEvent;
import order_service.repository.OrderRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxService outboxService;

    @Transactional
    public Order createOrder(Order order) {

        // 1. Save Order in MySQL
        Order savedOrder = orderRepository.save(order);

        // 2. Create Order Event
        OrderCreatedEvent event = new OrderCreatedEvent(
                null,
                savedOrder.getId(),
                savedOrder.getCustomerName(),
                savedOrder.getTotalAmount(),
                savedOrder.getCreatedAt()
        );

        // 3. Save Event in Outbox Table
        outboxService.saveEvent(event);

        // 4. Return Saved Order
        return savedOrder;
    }

    @Transactional(readOnly = true)
    public List<Order> getAllOrders() {
        return orderRepository.findAll();
    }

    @Transactional(readOnly = true)
    public Order getOrderById(Long id) {
        return orderRepository.findById(id)
                .orElseThrow(() ->
                        new RuntimeException("Order not found: " + id));
    }

    @Transactional
    public void deleteOrder(Long id) {

        if (!orderRepository.existsById(id)) {
            throw new RuntimeException("Order not found: " + id);
        }

        orderRepository.deleteById(id);
    }
}
