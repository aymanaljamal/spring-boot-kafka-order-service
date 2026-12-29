
package order_service.repository;

import order_service.entity.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {

    @Query(value = """
            SELECT *
            FROM outbox_events
            WHERE
                (
                    status = 'PENDING'
                    AND (
                        next_attempt_at IS NULL
                        OR next_attempt_at <= :now
                    )
                )
                OR
                (
                    status = 'PROCESSING'
                    AND locked_until <= :now
                )
            ORDER BY created_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> claimAvailableEvents(
            @Param("now") LocalDateTime now,
            @Param("batchSize") int batchSize
    );
}
