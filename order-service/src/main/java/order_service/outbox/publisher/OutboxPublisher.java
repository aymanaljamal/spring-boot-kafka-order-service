
package order_service.outbox.publisher;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import order_service.entity.OutboxEvent;
import order_service.kafka.constants.KafkaTopics;
import order_service.service.OutboxClaimService;
import order_service.service.OutboxStatusService;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxPublisher {

    private final OutboxClaimService claimService;
    private final OutboxStatusService statusService;

    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelay = 5000)
    public void publishPendingEvents() {

        List<OutboxEvent> events = claimService.claimEvents(10);

        for (OutboxEvent event : events) {
            publishEvent(event);
        }
    }

    private void publishEvent(OutboxEvent event) {

        try {
            kafkaTemplate.send(
                    KafkaTopics.ORDER_CREATED,
                    event.getAggregateId().toString(),
                    event.getPayload()
            ).get(150, TimeUnit.SECONDS);

            statusService.markAsPublished(event.getId());

            log.info(
                    "Outbox event {} published successfully",
                    event.getId()
            );

        } catch (Exception exception) {

            statusService.markAsFailed(
                    event.getId(),
                    exception
            );

            log.error(
                    "Failed to publish outbox event {}",
                    event.getId(),
                    exception
            );
        }
    }
}
