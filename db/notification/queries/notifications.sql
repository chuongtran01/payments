-- name: InsertNotification :execrows
INSERT INTO notifications (event_id, user_id, recipient, subject)
VALUES ($1, $2, $3, $4)
ON CONFLICT (event_id) DO NOTHING;

-- name: InsertDeadLetter :exec
INSERT INTO dead_letters (topic, partition, "offset", event_type, payload, error, deliveries)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (topic, partition, "offset") DO NOTHING;

-- name: ListDeadLetters :many
SELECT * FROM dead_letters
WHERE replayed_at IS NULL
ORDER BY failed_at;

-- name: MarkReplayed :exec
UPDATE dead_letters
SET replayed_at = now()
WHERE topic = $1 AND partition = $2 AND "offset" = $3;