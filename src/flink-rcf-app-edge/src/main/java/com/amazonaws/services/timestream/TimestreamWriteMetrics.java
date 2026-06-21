/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Meter;
import org.apache.flink.metrics.MeterView;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.SimpleCounter;

import com.amazonaws.services.timestreamwrite.model.Record;
import com.amazonaws.services.timestreamwrite.model.RejectedRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class TimestreamWriteMetrics implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(TimestreamWriteMetrics.class);
    private static final int DEFAULT_DLQ_MAX_SIZE = 10000;
    private static final int DLQ_LOG_INTERVAL_SECONDS = 60;

    private final int dlqMaxSize;
    private final String metricPrefix;

    private transient MetricGroup metricGroup;
    private transient Counter totalRecordsIn;
    private transient Counter totalRecordsWritten;
    private transient Counter totalRecordsRejected;
    private transient Counter totalRecordsFailed;
    private transient Counter totalBatches;
    private transient Counter totalBatchesFailed;
    private transient Meter recordWriteRate;
    private transient Meter recordRejectRate;
    private transient Meter recordFailRate;

    private transient Map<String, Counter> rejectReasonCounters;
    private transient Map<String, Meter> rejectReasonMeters;

    private final transient Deque<DeadLetterEntry> deadLetterQueue;
    private final transient AtomicLong dlqDroppedCount;
    private transient volatile long lastDlqLogTimestamp;

    public static class DeadLetterEntry implements Serializable {
        private static final long serialVersionUID = 1L;
        private final long timestamp;
        private final String reason;
        private final String recordDetails;
        private final String errorMessage;
        private final String errorType;

        public DeadLetterEntry(long timestamp, String reason, String recordDetails,
                               String errorMessage, String errorType) {
            this.timestamp = timestamp;
            this.reason = reason;
            this.recordDetails = recordDetails;
            this.errorMessage = errorMessage;
            this.errorType = errorType;
        }

        public long getTimestamp() { return timestamp; }
        public String getReason() { return reason; }
        public String getRecordDetails() { return recordDetails; }
        public String getErrorMessage() { return errorMessage; }
        public String getErrorType() { return errorType; }

        @Override
        public String toString() {
            return "DeadLetterEntry{" +
                    "timestamp=" + timestamp +
                    ", reason='" + reason + '\'' +
                    ", errorType='" + errorType + '\'' +
                    ", errorMessage='" + errorMessage + '\'' +
                    ", recordDetails='" + recordDetails + '\'' +
                    '}';
        }
    }

    public TimestreamWriteMetrics() {
        this("TimestreamWrite", DEFAULT_DLQ_MAX_SIZE);
    }

    public TimestreamWriteMetrics(String metricPrefix, int dlqMaxSize) {
        this.metricPrefix = metricPrefix;
        this.dlqMaxSize = dlqMaxSize;
        this.deadLetterQueue = new LinkedList<>();
        this.dlqDroppedCount = new AtomicLong(0);
        this.lastDlqLogTimestamp = 0L;
    }

    public void init(MetricGroup parentGroup) {
        this.metricGroup = parentGroup.addGroup(metricPrefix);

        this.totalRecordsIn = metricGroup.counter("records-in-total");
        this.totalRecordsWritten = metricGroup.counter("records-written-total");
        this.totalRecordsRejected = metricGroup.counter("records-rejected-total");
        this.totalRecordsFailed = metricGroup.counter("records-failed-total");
        this.totalBatches = metricGroup.counter("batches-total");
        this.totalBatchesFailed = metricGroup.counter("batches-failed-total");

        this.recordWriteRate = metricGroup.meter("records-written-rate",
                new MeterView(totalRecordsWritten, 60));
        this.recordRejectRate = metricGroup.meter("records-rejected-rate",
                new MeterView(totalRecordsRejected, 60));
        this.recordFailRate = metricGroup.meter("records-failed-rate",
                new MeterView(totalRecordsFailed, 60));

        this.rejectReasonCounters = new ConcurrentHashMap<>();
        this.rejectReasonMeters = new ConcurrentHashMap<>();

        metricGroup.gauge("dead-letter-queue-size", new Gauge<Integer>() {
            @Override
            public Integer getValue() {
                synchronized (deadLetterQueue) {
                    return deadLetterQueue.size();
                }
            }
        });

        metricGroup.gauge("dead-letter-queue-dropped-total", new Gauge<Long>() {
            @Override
            public Long getValue() {
                return dlqDroppedCount.get();
            }
        });

        metricGroup.gauge("records-rejected-gauge", new Gauge<Long>() {
            @Override
            public Long getValue() {
                return totalRecordsRejected.getCount();
            }
        });

        metricGroup.gauge("records-failed-gauge", new Gauge<Long>() {
            @Override
            public Long getValue() {
                return totalRecordsFailed.getCount();
            }
        });

        logger.info("TimestreamWriteMetrics initialized with prefix={}, dlqMaxSize={}",
                metricPrefix, dlqMaxSize);
    }

    private Counter getOrCreateReasonCounter(String reason) {
        return rejectReasonCounters.computeIfAbsent(reason, r -> {
            String safeName = sanitizeMetricName(r);
            Counter counter = new SimpleCounter();
            metricGroup.addGroup("reject-reasons", safeName)
                    .counter("count", counter);
            return counter;
        });
    }

    private Meter getOrCreateReasonMeter(String reason) {
        return rejectReasonMeters.computeIfAbsent(reason, r -> {
            String safeName = sanitizeMetricName(r);
            Counter counter = getOrCreateReasonCounter(reason);
            Meter meter = new MeterView(counter, 60);
            metricGroup.addGroup("reject-reasons", safeName)
                    .meter("rate", meter);
            return meter;
        });
    }

    private String sanitizeMetricName(String input) {
        if (input == null || input.isEmpty()) {
            return "unknown";
        }
        return input.replaceAll("[^a-zA-Z0-9_.-]", "_")
                .replaceAll("_+", "_")
                .toLowerCase();
    }

    public void markRecordsIn(int count) {
        totalRecordsIn.inc(count);
    }

    public void markBatchWritten(int recordCount) {
        totalBatches.inc();
        totalRecordsWritten.inc(recordCount);
    }

    public void markRecordsRejected(List<RejectedRecord> rejectedRecords, List<Record> originalBatch) {
        totalRecordsRejected.inc(rejectedRecords.size());
        long now = System.currentTimeMillis();

        for (RejectedRecord rejected : rejectedRecords) {
            String reason = rejected.getReason();
            if (reason == null) reason = "UNKNOWN";

            getOrCreateReasonCounter(reason).inc();
            getOrCreateReasonMeter(reason).markEvent();

            int recordIndex = rejected.getRecordIndex() != null ? rejected.getRecordIndex() : -1;
            String recordDetails = "index=" + recordIndex;
            if (recordIndex >= 0 && recordIndex < originalBatch.size()) {
                Record rec = originalBatch.get(recordIndex);
                recordDetails = buildRecordDetails(rec, recordIndex);
            }

            addToDeadLetterQueue(new DeadLetterEntry(
                    now,
                    reason,
                    recordDetails,
                    rejected.toString(),
                    "RejectedRecordsException"
            ));
        }

        maybeLogDlqSummary();
    }

    public void markBatchFailed(List<Record> failedBatch, Exception exception) {
        totalBatches.inc();
        totalBatchesFailed.inc();
        totalRecordsFailed.inc(failedBatch.size());

        String errorType = exception.getClass().getSimpleName();
        String errorMessage = exception.getMessage() != null ? exception.getMessage() : "null";
        long now = System.currentTimeMillis();

        String reason = classifyException(exception);
        getOrCreateReasonCounter(reason).inc(failedBatch.size());
        getOrCreateReasonMeter(reason).markEvent(failedBatch.size());

        int sampleSize = Math.min(failedBatch.size(), 5);
        for (int i = 0; i < sampleSize; i++) {
            Record rec = failedBatch.get(i);
            addToDeadLetterQueue(new DeadLetterEntry(
                    now,
                    reason,
                    buildRecordDetails(rec, i),
                    errorMessage,
                    errorType
            ));
        }

        maybeLogDlqSummary();
    }

    private String classifyException(Exception e) {
        if (e == null) return "UNKNOWN_EXCEPTION";

        String simpleName = e.getClass().getSimpleName();

        if (simpleName.contains("Throttling") || simpleName.contains("TooMany")) {
            return "THROTTLING";
        }
        if (simpleName.contains("Timeout") || simpleName.contains("SocketTimeout")) {
            return "TIMEOUT";
        }
        if (simpleName.contains("ResourceNotFound") || simpleName.contains("ResourceNotFound")) {
            return "RESOURCE_NOT_FOUND";
        }
        if (simpleName.contains("AccessDenied") || simpleName.contains("Unauthorized")) {
            return "ACCESS_DENIED";
        }
        if (simpleName.contains("Validation") || simpleName.contains("Invalid")) {
            return "VALIDATION_ERROR";
        }
        if (simpleName.contains("Internal") || simpleName.contains("Service")) {
            return "SERVICE_INTERNAL_ERROR";
        }
        if (simpleName.contains("Network") || simpleName.contains("Connection") || simpleName.contains("UnknownHost")) {
            return "NETWORK_ERROR";
        }

        return simpleName.toUpperCase();
    }

    private String buildRecordDetails(Record rec, int index) {
        StringBuilder sb = new StringBuilder();
        sb.append("index=").append(index);
        try {
            if (rec.getMeasureName() != null) {
                sb.append(", measureName=").append(rec.getMeasureName());
            }
            if (rec.getMeasureValue() != null) {
                sb.append(", measureValue=").append(truncate(rec.getMeasureValue(), 100));
            }
            if (rec.getTime() != null) {
                sb.append(", time=").append(rec.getTime());
            }
            if (rec.getDimensions() != null && !rec.getDimensions().isEmpty()) {
                sb.append(", dims=");
                rec.getDimensions().forEach(d ->
                        sb.append(d.getName()).append("=").append(truncate(d.getValue(), 50)).append("|")
                );
                if (sb.charAt(sb.length() - 1) == '|') {
                    sb.setLength(sb.length() - 1);
                }
            }
        } catch (Exception e) {
            sb.append("<error-building-details:").append(e.getMessage()).append(">");
        }
        return sb.toString();
    }

    private String truncate(String s, int maxLen) {
        if (s == null) return "null";
        if (s.length() <= maxLen) return s;
        return s.substring(0, maxLen) + "...";
    }

    private void addToDeadLetterQueue(DeadLetterEntry entry) {
        synchronized (deadLetterQueue) {
            while (deadLetterQueue.size() >= dlqMaxSize) {
                deadLetterQueue.pollFirst();
                dlqDroppedCount.incrementAndGet();
            }
            deadLetterQueue.addLast(entry);
        }
    }

    public List<DeadLetterEntry> drainDeadLetterQueue() {
        synchronized (deadLetterQueue) {
            if (deadLetterQueue.isEmpty()) {
                return Collections.emptyList();
            }
            List<DeadLetterEntry> drained = new ArrayList<>(deadLetterQueue);
            deadLetterQueue.clear();
            return drained;
        }
    }

    public List<DeadLetterEntry> peekDeadLetterQueue() {
        synchronized (deadLetterQueue) {
            return new ArrayList<>(deadLetterQueue);
        }
    }

    public int getDlqSize() {
        synchronized (deadLetterQueue) {
            return deadLetterQueue.size();
        }
    }

    public long getDlqDroppedCount() {
        return dlqDroppedCount.get();
    }

    private void maybeLogDlqSummary() {
        long now = System.currentTimeMillis();
        if (now - lastDlqLogTimestamp >= DLQ_LOG_INTERVAL_SECONDS * 1000L) {
            synchronized (this) {
                if (now - lastDlqLogTimestamp >= DLQ_LOG_INTERVAL_SECONDS * 1000L) {
                    lastDlqLogTimestamp = now;
                    logDlqSummary();
                }
            }
        }
    }

    public void logDlqSummary() {
        StringBuilder sb = new StringBuilder();
        sb.append("\n========== TIMESTREAM WRITE FAILURE SUMMARY ==========\n");
        sb.append(String.format("  Records In:          %d%n", totalRecordsIn.getCount()));
        sb.append(String.format("  Records Written:     %d%n", totalRecordsWritten.getCount()));
        sb.append(String.format("  Records Rejected:    %d (rate: %.2f/min)%n",
                totalRecordsRejected.getCount(), recordRejectRate.getRate() * 60));
        sb.append(String.format("  Records Failed:      %d (rate: %.2f/min)%n",
                totalRecordsFailed.getCount(), recordFailRate.getRate() * 60));
        sb.append(String.format("  Batches Total:       %d%n", totalBatches.getCount()));
        sb.append(String.format("  Batches Failed:      %d%n", totalBatchesFailed.getCount()));
        sb.append(String.format("  DLQ Current Size:    %d%n", getDlqSize()));
        sb.append(String.format("  DLQ Dropped Total:   %d%n", getDlqDroppedCount()));
        sb.append("  Reject Reasons Breakdown:\n");

        Map<String, Long> reasonCounts = new HashMap<>();
        for (Map.Entry<String, Counter> entry : rejectReasonCounters.entrySet()) {
            reasonCounts.put(entry.getKey(), entry.getValue().getCount());
        }
        if (reasonCounts.isEmpty()) {
            sb.append("    (none)\n");
        } else {
            reasonCounts.entrySet().stream()
                    .sorted((a, b) -> Long.compare(b.getValue(), a.getValue()))
                    .forEach(e -> sb.append(String.format("    %-40s %d%n", e.getKey(), e.getValue())));
        }

        if (getDlqSize() > 0) {
            sb.append("  Sample DLQ Entries (up to 3):\n");
            List<DeadLetterEntry> samples = peekDeadLetterQueue();
            for (int i = 0; i < Math.min(3, samples.size()); i++) {
                sb.append("    [").append(i).append("] ").append(samples.get(i)).append("\n");
            }
        }
        sb.append("======================================================\n");

        if (totalRecordsRejected.getCount() > 0 || totalRecordsFailed.getCount() > 0) {
            logger.warn(sb.toString());
        } else {
            logger.info(sb.toString());
        }
    }

    public long getTotalRecordsIn() { return totalRecordsIn != null ? totalRecordsIn.getCount() : 0; }
    public long getTotalRecordsWritten() { return totalRecordsWritten != null ? totalRecordsWritten.getCount() : 0; }
    public long getTotalRecordsRejected() { return totalRecordsRejected != null ? totalRecordsRejected.getCount() : 0; }
    public long getTotalRecordsFailed() { return totalRecordsFailed != null ? totalRecordsFailed.getCount() : 0; }
    public long getTotalBatches() { return totalBatches != null ? totalBatches.getCount() : 0; }
    public long getTotalBatchesFailed() { return totalBatchesFailed != null ? totalBatchesFailed.getCount() : 0; }

    public double getWriteRate() { return recordWriteRate != null ? recordWriteRate.getRate() : 0; }
    public double getRejectRate() { return recordRejectRate != null ? recordRejectRate.getRate() : 0; }
    public double getFailRate() { return recordFailRate != null ? recordFailRate.getRate() : 0; }

    public Map<String, Long> getRejectReasonBreakdown() {
        Map<String, Long> result = new HashMap<>();
        if (rejectReasonCounters != null) {
            for (Map.Entry<String, Counter> e : rejectReasonCounters.entrySet()) {
                result.put(e.getKey(), e.getValue().getCount());
            }
        }
        return result;
    }
}
