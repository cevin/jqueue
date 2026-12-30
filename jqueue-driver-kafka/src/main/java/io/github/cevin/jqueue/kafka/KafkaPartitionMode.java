package io.github.cevin.jqueue.kafka;

/** Controls concurrent execution within a partition. Different partitions can always run in parallel. */
public enum KafkaPartitionMode {

    SERIAL("serial"),
    PARALLEL("parallel");

    private final String code;

    KafkaPartitionMode(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }

    public static KafkaPartitionMode fromCode(String code) {

        if (code == null) {
            return null;
        }

        for (KafkaPartitionMode mode : values()) {

            if (mode.code.equalsIgnoreCase(code.trim())) {
                return mode;
            }

        }

        return null;

    }
}
