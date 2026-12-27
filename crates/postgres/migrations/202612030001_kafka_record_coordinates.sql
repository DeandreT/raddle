ALTER TABLE raddle_jobs
    ADD COLUMN kafka_topic text,
    ADD COLUMN kafka_partition integer,
    ADD COLUMN kafka_offset bigint,
    ADD CONSTRAINT raddle_jobs_kafka_coordinates CHECK (
        num_nonnulls(kafka_topic, kafka_partition, kafka_offset) IN (0, 3)
        AND octet_length(kafka_topic) BETWEEN 1 AND 249
        AND kafka_partition >= 0
        AND kafka_offset >= 0
    );
