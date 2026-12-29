package order_service.service;

import lombok.RequiredArgsConstructor;

import order_service.entity.OutboxEvent;
import order_service.outbox.enums.OutboxStatus;
import order_service.repository.OutboxRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

@Service
@RequiredArgsConstructor
public class OutboxClaimService {

    private final OutboxRepository outboxRepository;

    @Transactional
    public List<OutboxEvent> claimEvents(int batchSize) {

        LocalDateTime now = LocalDateTime.now();

        // 1. Find available events and lock their rows
        List<OutboxEvent> events
                = outboxRepository.claimAvailableEvents(now, batchSize);

        // 2. Mark events as PROCESSING
        for (OutboxEvent event : events) {

            event.setStatus(OutboxStatus.PROCESSING);

            // 3. Set lease expiration to 60 seconds
            event.setLockedUntil(now.plusSeconds(180));
        }

        // 4. Changes are persisted when transaction commits
        return events;
    }
}
