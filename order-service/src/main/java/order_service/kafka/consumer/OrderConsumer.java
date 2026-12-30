
package order_service.kafka.consumer;

import tools.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import order_service.kafka.constants.KafkaTopics;
import order_service.kafka.event.OrderCreatedEvent;
import order_service.service.IdempotencyService;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderConsumer {

    private final ObjectMapper objectMapper;
    private final IdempotencyService idempotencyService;

    @KafkaListener(
            topics = KafkaTopics.ORDER_CREATED,
            groupId = "order-service-group"
    )
    public void consume(String payload) {

        try {
            OrderCreatedEvent event = objectMapper.readValue(
                    payload,
                    OrderCreatedEvent.class
            );

            idempotencyService.processEvent(event);

        } catch (Exception exception) {

            log.error(
                    "Failed to process Kafka message: {}",
                    payload,
                    exception
            );

            throw new IllegalStateException(
                    "Order event processing failed",
                    exception
            );
        }
    }
}
