
package order_service.service;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import lombok.RequiredArgsConstructor;
import order_service.entity.OutboxEvent;
import order_service.enums.EventType;
import order_service.kafka.event.OrderCreatedEvent;
import order_service.outbox.enums.OutboxStatus;
import order_service.repository.OutboxRepository;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Service
@RequiredArgsConstructor
public class OutboxService {

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public void saveEvent(OrderCreatedEvent event) {

        try {
            // 1. Create Outbox Event with temporary payload
            OutboxEvent outboxEvent = OutboxEvent.builder()
                    .aggregateId(event.orderId())
                    .eventType(EventType.ORDER_CREATED)
                    .payload("{}")
                    .status(OutboxStatus.PENDING)
                    .retryCount(0)
                    .build();

            // 2. Save and generate Outbox ID
            outboxEvent = outboxRepository.saveAndFlush(outboxEvent);

            // 3. Create Event with generated eventId
            OrderCreatedEvent eventWithId = new OrderCreatedEvent(
                    outboxEvent.getId(),
                    event.orderId(),
                    event.customerName(),
                    event.totalAmount(),
                    event.createdAt()
            );

            // 4. Serialize Event to JSON
            String payload = objectMapper.writeValueAsString(eventWithId);

            // 5. Update Outbox payload
            outboxEvent.setPayload(payload);

        } catch (JacksonException exception) {

            throw new IllegalStateException(
                    "Failed to serialize OrderCreatedEvent",
                    exception
            );
        }
    }
}
