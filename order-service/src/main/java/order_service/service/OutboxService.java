
package order_service.service;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;

import order_service.entity.OutboxEvent;
import order_service.enums.EventType;
import order_service.kafka.event.OrderCreatedEvent;
import order_service.outbox.enums.OutboxStatus;
import order_service.repository.OutboxRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class OutboxService {

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public void saveEvent(OrderCreatedEvent event) {

        try {
            // 1. Convert Java Event to JSON
            String payload = objectMapper.writeValueAsString(event);

            // 2. Create Outbox Event
            OutboxEvent outboxEvent = OutboxEvent.builder()
                    .aggregateId(event.orderId())
                    .eventType(EventType.ORDER_CREATED)
                    .payload(payload)
                    .status(OutboxStatus.PENDING)
                    .retryCount(0)
                    .build();

            // 3. Save Event in MySQL
            outboxRepository.save(outboxEvent);

        } catch (JacksonException exception) {

            throw new IllegalStateException(
                    "Failed to serialize OrderCreatedEvent",
                    exception
            );
        }
    }
}
