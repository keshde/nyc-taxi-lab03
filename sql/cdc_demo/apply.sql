
BEGIN;

DO $$
DECLARE
    event_record RECORD;
    current_checkpoint BIGINT;
    latest_event_id BIGINT;
BEGIN
    -- Lock the checkpoint to prevent concurrent consumers.
    SELECT last_event_id
    INTO current_checkpoint
    FROM cdc_demo.checkpoint
    WHERE singleton = true
    FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION
            'CDC checkpoint is not initialized. Run reset.sql first.';
    END IF;

    -- Start from the existing checkpoint.
    latest_event_id := current_checkpoint;

    -- Process new events in event_id order.
    FOR event_record IN
        SELECT event_id, op, customer_id, city
        FROM cdc_demo.change_log
        WHERE event_id > current_checkpoint
        ORDER BY event_id
    LOOP

        IF event_record.op IN ('I', 'U') THEN

            INSERT INTO cdc_demo.target_customers
                (customer_id, city)
            VALUES
                (event_record.customer_id, event_record.city)
            ON CONFLICT (customer_id)
            DO UPDATE SET
                city = EXCLUDED.city;

        ELSIF event_record.op = 'D' THEN

            DELETE FROM cdc_demo.target_customers
            WHERE customer_id = event_record.customer_id;

        END IF;

        -- Track the last event actually processed.
        latest_event_id := event_record.event_id;

    END LOOP;

    -- Update checkpoint in the same transaction.
    UPDATE cdc_demo.checkpoint
    SET last_event_id = latest_event_id
    WHERE singleton = true;

END;
$$;

COMMIT;
