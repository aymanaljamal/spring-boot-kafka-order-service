
package order_service.service;

import lombok.RequiredArgsConstructor;

import order_service.entity.OutboxEvent;
import order_service.outbox.enums.OutboxStatus;
import order_service.repository.OutboxRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
public class OutboxStatusService {

    private final OutboxRepository outboxRepository;

    @Transactional
    public void markAsPublished(Long eventId) {

        OutboxEvent event = getEvent(eventId);

        event.setStatus(OutboxStatus.PUBLISHED);
        event.setPublishedAt(LocalDateTime.now());
        event.setLockedUntil(null);
        event.setLastError(null);
    }

    @Transactional
    public void markAsFailed(Long eventId, Exception exception) {

        OutboxEvent event = getEvent(eventId);

        int retryCount = event.getRetryCount() + 1;

        event.setRetryCount(retryCount);
        event.setLastError(exception.getMessage());
        event.setLockedUntil(null);

        if (retryCount >= 5) {

            event.setStatus(OutboxStatus.FAILED);
            event.setNextAttemptAt(null);

        } else {

            event.setStatus(OutboxStatus.PENDING);

            long delaySeconds = (long) Math.pow(2, retryCount);

            event.setNextAttemptAt(
                    LocalDateTime.now().plusSeconds(delaySeconds)
            );
        }
    }

    private OutboxEvent getEvent(Long eventId) {

        return outboxRepository.findById(eventId)
                .orElseThrow(() ->
                        new IllegalStateException(
                                "Outbox event not found: " + eventId
                        )
                );
    }
}
