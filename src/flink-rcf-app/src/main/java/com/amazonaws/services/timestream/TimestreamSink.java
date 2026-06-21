/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWrite;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWriteClientBuilder;
import com.amazonaws.services.timestreamwrite.model.*;
import com.amazonaws.services.timestreamwrite.model.Record;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.stream.Collectors;

public class TimestreamSink extends RichSinkFunction<List<TimestreamPoint>> implements CheckpointedFunction {

	private static final long serialVersionUID = -2385268979569454729L;
	private static final long RECORDS_FLUSH_INTERVAL_MILLISECONDS = 60L * 1000L;
	private static final long DLQ_SUMMARY_LOG_INTERVAL_MS = 5L * 60L * 1000L;

	private final Logger logger = LoggerFactory.getLogger(getClass());
	private final String region;
	private final String db;
	private final String table;
	private final Integer batchSize;
	private final BlockingQueue<Record> bufferedRecords;
	private transient ListState<Record> checkPointedState;
	private transient AmazonTimestreamWrite writeClient;
	private long emptyListTimestamp;
	private long lastSummaryLogTimestamp;

	private final TimestreamWriteMetrics writeMetrics;

	public TimestreamSink(String region, String databaseName, String tableName, int batchSize) {
		this.region = region;
		this.db = databaseName;
		this.table = tableName;
		this.batchSize = batchSize;
		this.bufferedRecords = new LinkedBlockingQueue<>();
		this.emptyListTimestamp = System.currentTimeMillis();
		this.lastSummaryLogTimestamp = 0L;
		this.writeMetrics = new TimestreamWriteMetrics(
				"TimestreamWrite_" + sanitizeForMetric(databaseName) + "_" + sanitizeForMetric(tableName),
				10000
		);
	}

	private static String sanitizeForMetric(String name) {
		if (name == null || name.isEmpty()) return "unknown";
		return name.replaceAll("[^a-zA-Z0-9_-]", "_");
	}

	@Override
	public void open(Configuration parameters) throws Exception {
		super.open(parameters);

		final ClientConfiguration clientConfiguration = new ClientConfiguration().withMaxConnections(5000)
				.withRequestTimeout(20 * 1000).withMaxErrorRetry(10);

		this.writeClient = AmazonTimestreamWriteClientBuilder.standard().withRegion(this.region)
				.withClientConfiguration(clientConfiguration).build();

		this.writeMetrics.init(getRuntimeContext().getMetricGroup());

		logger.info("TimestreamSink initialized: region={}, db={}, table={}, batchSize={}",
				region, db, table, batchSize);
	}

	@Override
	public void invoke(List<TimestreamPoint> points, @SuppressWarnings("rawtypes") Context context) {
		List<Record> records = createRecordList(points);
		writeMetrics.markRecordsIn(records.size());
		bufferedRecords.addAll(records);

		if (shouldPublish()) {
			while (!bufferedRecords.isEmpty()) {
				List<Record> recordsToSend = new ArrayList<>(batchSize);
				bufferedRecords.drainTo(recordsToSend, batchSize);
				writeBatch(recordsToSend);
			}
		}

		maybeLogSummary();
	}

	private List<Record> createRecordList(List<TimestreamPoint> pointsCollection) {
			return pointsCollection.stream().map
					  (
							point -> new Record()
							.withDimensions
							(
							  point.getDimensions().entrySet().stream().map
							  (
							    entry -> new Dimension()
							    .withValue(entry.getValue())
							    .withName(entry.getKey())
							   )
							    .collect(Collectors.toList())
							)
							.withMeasureValue(point.getMeasureValue()).withTimeUnit(point.getTimeUnit())
							.withMeasureName(point.getMeasureName())
							.withMeasureValueType(point.getMeasureValueType())
							.withTime(String.valueOf(point.getTime()))
					  )
					  .collect(Collectors.toList());
	}

	private void writeBatch(List<Record> recordsToSend) {
		WriteRecordsRequest writeRecordsRequest = new WriteRecordsRequest().withDatabaseName(this.db)
				.withTableName(this.table).withRecords(recordsToSend);

		try {
			WriteRecordsResult writeRecordsResult = this.writeClient.writeRecords(writeRecordsRequest);
			int statusCode = writeRecordsResult.getSdkHttpMetadata().getHttpStatusCode();
			logger.debug("writeRecords Status: {}, records: {}", statusCode, recordsToSend.size());
			writeMetrics.markBatchWritten(recordsToSend.size());
			emptyListTimestamp = System.currentTimeMillis();

		} catch (RejectedRecordsException e) {
			List<RejectedRecord> rejectedRecords = e.getRejectedRecords();
			int rejectedCount = rejectedRecords != null ? rejectedRecords.size() : 0;
			int acceptedCount = recordsToSend.size() - rejectedCount;

			if (acceptedCount > 0) {
				writeMetrics.markBatchWritten(acceptedCount);
			}

			logger.warn("Rejected Records: {} rejected out of {} ({} accepted) for table {}.{}",
					rejectedCount, recordsToSend.size(), acceptedCount, db, table);

			if (rejectedRecords != null && !rejectedRecords.isEmpty()) {
				for (int i = Math.min(rejectedRecords.size() - 1, 9); i >= 0; i--) {
					RejectedRecord rr = rejectedRecords.get(i);
					logger.warn("  Rejected[{}]: index={}, reason={}",
							i, rr.getRecordIndex(), rr.getReason());
				}
				if (rejectedRecords.size() > 10) {
					logger.warn("  ... and {} more rejected records", rejectedRecords.size() - 10);
				}
				writeMetrics.markRecordsRejected(rejectedRecords, recordsToSend);
			}

		} catch (Exception e) {
			logger.error("Timestream write FAILED for table {}.{}: batchSize={}, errorType={}, message={}",
					db, table, recordsToSend.size(), e.getClass().getSimpleName(), e.getMessage(), e);
			writeMetrics.markBatchFailed(recordsToSend, e);

			handleRetryableError(recordsToSend, e);
		}
	}

	private void handleRetryableError(List<Record> recordsToSend, Exception exception) {
		String errorType = exception.getClass().getSimpleName();
		boolean isRetryable = isRetryableException(exception);

		if (isRetryable) {
			logger.warn("Retryable error detected ({}), re-queuing {} records back to buffer",
					errorType, recordsToSend.size());
			try {
				List<Record> reversed = new ArrayList<>(recordsToSend);
				java.util.Collections.reverse(reversed);
				for (Record r : reversed) {
					bufferedRecords.offer(r, 0, java.util.concurrent.TimeUnit.MILLISECONDS);
				}
			} catch (Exception offerException) {
				logger.error("Failed to re-queue records after retryable error, data loss possible!",
						offerException);
			}
		} else {
			logger.error("Non-retryable error detected ({}), {} records have been sent to DLQ",
					errorType, recordsToSend.size());
		}
	}

	private boolean isRetryableException(Exception e) {
		if (e == null) return false;
		String name = e.getClass().getSimpleName();
		return name.contains("Throttling")
				|| name.contains("Timeout")
				|| name.contains("SocketTimeout")
				|| name.contains("InternalFailure")
				|| name.contains("ServiceUnavailable")
				|| name.contains("Connection")
				|| name.contains("Network")
				|| (e.getMessage() != null && e.getMessage().contains("timeout"));
	}

	private boolean shouldPublish() {
		if (bufferedRecords.size() >= batchSize) {
			logger.debug("Batch of size {} should get published (reached batchSize={})",
					bufferedRecords.size(), batchSize);
			return true;
		} else if (System.currentTimeMillis() - emptyListTimestamp >= RECORDS_FLUSH_INTERVAL_MILLISECONDS
				&& !bufferedRecords.isEmpty()) {
			logger.debug("Records after flush interval should get published: size={}",
					bufferedRecords.size());
			return true;
		}
		return false;
	}

	private void maybeLogSummary() {
		long now = System.currentTimeMillis();
		if (now - lastSummaryLogTimestamp >= DLQ_SUMMARY_LOG_INTERVAL_MS) {
			synchronized (this) {
				if (now - lastSummaryLogTimestamp >= DLQ_SUMMARY_LOG_INTERVAL_MS) {
					lastSummaryLogTimestamp = now;
					writeMetrics.logDlqSummary();
				}
			}
		}
	}

	@Override
	public void close() throws Exception {
		logger.info("TimestreamSink closing: flushing remaining {} records", bufferedRecords.size());

		while (!bufferedRecords.isEmpty()) {
			List<Record> recordsToSend = new ArrayList<>(batchSize);
			bufferedRecords.drainTo(recordsToSend, batchSize);
			writeBatch(recordsToSend);
		}

		writeMetrics.logDlqSummary();
		List<TimestreamWriteMetrics.DeadLetterEntry> dlqSnapshot = writeMetrics.peekDeadLetterQueue();
		if (!dlqSnapshot.isEmpty()) {
			logger.error("DEAD LETTER QUEUE FINAL SNAPSHOT ({} entries):", dlqSnapshot.size());
			int limit = Math.min(dlqSnapshot.size(), 20);
			for (int i = 0; i < limit; i++) {
				logger.error("  DLQ[{}]: {}", i, dlqSnapshot.get(i));
			}
			if (dlqSnapshot.size() > limit) {
				logger.error("  ... and {} more DLQ entries omitted", dlqSnapshot.size() - limit);
			}
		}

		long totalIn = writeMetrics.getTotalRecordsIn();
		long totalWritten = writeMetrics.getTotalRecordsWritten();
		long totalRejected = writeMetrics.getTotalRecordsRejected();
		long totalFailed = writeMetrics.getTotalRecordsFailed();
		long loss = totalIn - totalWritten;
		double lossRate = totalIn > 0 ? (loss * 100.0 / totalIn) : 0.0;

		StringBuilder finalSummary = new StringBuilder();
		finalSummary.append("\n========== TIMESTREAM SINK FINAL STATISTICS ==========\n");
		finalSummary.append(String.format("  Target:              %s.%s (%s)%n", db, table, region));
		finalSummary.append(String.format("  Total Records In:    %d%n", totalIn));
		finalSummary.append(String.format("  Total Written:       %d%n", totalWritten));
		finalSummary.append(String.format("  Total Rejected:      %d%n", totalRejected));
		finalSummary.append(String.format("  Total Failed:        %d%n", totalFailed));
		finalSummary.append(String.format("  Net Data Loss:       %d (%.4f%%)%n", loss, lossRate));
		finalSummary.append(String.format("  Total Batches:       %d%n", writeMetrics.getTotalBatches()));
		finalSummary.append(String.format("  Failed Batches:      %d%n", writeMetrics.getTotalBatchesFailed()));
		finalSummary.append(String.format("  DLQ Final Size:      %d%n", writeMetrics.getDlqSize()));
		finalSummary.append(String.format("  DLQ Dropped Total:   %d%n", writeMetrics.getDlqDroppedCount()));
		if (!writeMetrics.getRejectReasonBreakdown().isEmpty()) {
			finalSummary.append("  Reject Reason Breakdown:\n");
			writeMetrics.getRejectReasonBreakdown().entrySet().stream()
					.sorted((a, b) -> Long.compare(b.getValue(), a.getValue()))
					.forEach(e -> finalSummary.append(String.format("    %-40s %d%n", e.getKey(), e.getValue())));
		}
		finalSummary.append("======================================================");

		if (loss > 0) {
			logger.error(finalSummary.toString());
			logger.error("!!! DATA LOSS DETECTED: {} records lost to Timestream table {}.{} !!!",
					loss, db, table);
		} else {
			logger.info(finalSummary.toString());
		}

		if (writeClient != null) {
			try {
				writeClient.shutdown();
			} catch (Exception e) {
				logger.warn("Error shutting down Timestream write client", e);
			}
		}
		super.close();
	}

	@Override
	public void snapshotState(FunctionSnapshotContext functionSnapshotContext) throws Exception {
		checkPointedState.clear();
		for (Record bufferedRecord : bufferedRecords) {
			checkPointedState.add(bufferedRecord);
		}
		logger.debug("Checkpoint snapshot: {} buffered records saved", bufferedRecords.size());
	}

	@Override
	public void initializeState(FunctionInitializationContext functionInitializationContext) throws Exception {
		ListStateDescriptor<Record> descriptor = new ListStateDescriptor<>("recordList", Record.class);

		checkPointedState = functionInitializationContext.getOperatorStateStore().getListState(descriptor);

		if (functionInitializationContext.isRestored()) {
			int restored = 0;
			for (Record element : checkPointedState.get()) {
				bufferedRecords.add(element);
				restored++;
			}
			logger.info("Checkpoint restored: {} buffered records recovered", restored);
		}
	}

	public TimestreamWriteMetrics getWriteMetrics() {
		return writeMetrics;
	}
}
