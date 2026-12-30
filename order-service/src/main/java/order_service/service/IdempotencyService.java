
package order_service.service;

import lombok.RequiredArgsConstructor;

import order_service.entity.Order;
import order_service.kafka.event.OrderCreatedEvent;
import order_service.repository.OrderRepository;
import order_service.repository.ProcessedEventRepository;
import order_service.enums.OrderStatus;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
public class IdempotencyService {

    private final ProcessedEventRepository processedEventRepository;
    private final OrderRepository orderRepository;

    @Transactional
    public void processEvent(OrderCreatedEvent event) {

        int inserted = processedEventRepository.insertIfAbsent(
                event.eventId(),
                LocalDateTime.now()
        );

        if (inserted == 0) {
            System.out.println(
                    "Duplicate event ignored: " + event.eventId()
            );
            return;
        }

        Order order = orderRepository.findById(event.orderId())
                .orElseThrow(() ->
                        new IllegalStateException(
                                "Order not found: " + event.orderId()
                        )
                );

        // Demonstration business operation
        order.setStatus(OrderStatus.CONFIRMED);

        orderRepository.save(order);

        System.out.println(
                "Event processed successfully: " + event.eventId()
        );
    }
}
