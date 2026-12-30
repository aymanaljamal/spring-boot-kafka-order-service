
package order_service.repository;

import order_service.entity.ProcessedEvent;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;

public interface ProcessedEventRepository
        extends JpaRepository<ProcessedEvent, Long> {

    @Modifying
    @Query(value = """
            INSERT IGNORE INTO processed_events
                (event_id, processed_at)
            VALUES
                (:eventId, :processedAt)
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("eventId") Long eventId,
            @Param("processedAt") LocalDateTime processedAt
    );
}
