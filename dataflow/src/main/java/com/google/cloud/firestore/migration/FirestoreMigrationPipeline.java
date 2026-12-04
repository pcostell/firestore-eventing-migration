/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.firestore.migration;

import com.google.cloud.firestore.v1.FirestoreClient;
import java.io.IOException;
import org.apache.beam.runners.dataflow.DataflowPipelineJob;
import org.apache.beam.runners.dataflow.options.DataflowPipelineOptions;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.Validation.Required;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.io.gcp.firestore.FirestoreIO;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.StructuredQuery;
import com.google.firestore.v1.PartitionQueryRequest;
import com.google.firestore.v1.RunQueryResponse;
import org.apache.beam.sdk.transforms.Create;

public class FirestoreMigrationPipeline {

  static final int DEFAULT_PARTITION_COUNT = 5000;
  static final String SHADOW_JOURNAL_COLLECTION_ID = "_ShadowJournal";

  public interface MigrationOptions extends DataflowPipelineOptions {
    @Description("Source project ID")
    @Required
    String getSourceProject();
    void setSourceProject(String value);

    @Description("Source database ID")
    @Required
    String getSourceDatabase();
    void setSourceDatabase(String value);

    @Description("Destination project ID")
    @Required
    String getDestinationProject();
    void setDestinationProject(String value);

    @Description("Destination database ID")
    @Required
    String getDestinationDatabase();
    void setDestinationDatabase(String value);
  }

  public static void main(String[] args) {
    MigrationOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().as(MigrationOptions.class);
    configureFirestoreOptions(options);
    Pipeline p = Pipeline.create(options);

    PCollection<PartitionQueryRequest> partitionRequests =
        createPartitionQueryRequests(p, options.getSourceProject(), options.getSourceDatabase());

    PCollection<RunQueryResponse> responses = partitionRequests
        .apply("PartitionQuery", FirestoreIO.v1().read().partitionQuery().build())
        .apply("RunQuery", FirestoreIO.v1().read().runQuery().build());

    extractAndFilterDocuments(responses)
        .apply("WriteWithHWM", ParDo.of(new WriteWithHWMFn(options.getDestinationProject(), options.getDestinationDatabase())));

    PipelineResult result = p.run();
    if (result instanceof DataflowPipelineJob) {
      String jobId = ((DataflowPipelineJob) result).getJobId();
      System.out.println(formatJobSubmissionSummary(jobId, options.getProject(), options.getRegion()));
    }
  }

  static String formatJobSubmissionSummary(String jobId, String project, String region) {
    return "Submitted Dataflow backfill job: "
        + jobId
        + System.lineSeparator()
        + "Console URL: https://console.cloud.google.com/dataflow/jobs/"
        + region
        + "/"
        + jobId
        + "?project="
        + project;
  }

  /**
   * Aligns Beam's {@link org.apache.beam.sdk.io.gcp.firestore.FirestoreOptions} with the source
   * project and database so {@code FirestoreIO} sends matching {@code x-goog-request-params}
   * routing headers for cross-project and named-database reads.
   */
  static void configureFirestoreOptions(MigrationOptions options) {
    org.apache.beam.sdk.io.gcp.firestore.FirestoreOptions firestoreOptions =
        options.as(org.apache.beam.sdk.io.gcp.firestore.FirestoreOptions.class);
    firestoreOptions.setFirestoreProject(options.getSourceProject());
    firestoreOptions.setFirestoreDb(options.getSourceDatabase());
  }

  /**
   * Builds a kindless, all-descendants {@link PartitionQueryRequest} that scans every document
   * across all root collections and arbitrarily nested subcollections (including documents under
   * virtual/missing parent documents).
   */
  static PartitionQueryRequest buildFullDatabasePartitionQueryRequest(
      String sourceProject, String sourceDatabase) {
    return PartitionQueryRequest.newBuilder()
        .setParent("projects/" + sourceProject + "/databases/" + sourceDatabase + "/documents")
        .setStructuredQuery(
            StructuredQuery.newBuilder()
                .addFrom(
                    StructuredQuery.CollectionSelector.newBuilder()
                        .setAllDescendants(true)
                        .build())
                .addOrderBy(
                    StructuredQuery.Order.newBuilder()
                        .setField(
                            StructuredQuery.FieldReference.newBuilder()
                                .setFieldPath("__name__")
                                .build())
                        .setDirection(StructuredQuery.Direction.ASCENDING)
                        .build()))
        .setPartitionCount(DEFAULT_PARTITION_COUNT)
        .build();
  }

  static PCollection<PartitionQueryRequest> createPartitionQueryRequests(
      Pipeline p, String sourceProject, String sourceDatabase) {
    return p.apply(
        "CreateFullDatabasePartitionQuery",
        Create.of(buildFullDatabasePartitionQueryRequest(sourceProject, sourceDatabase)));
  }

  static PCollection<Document> extractAndFilterDocuments(PCollection<RunQueryResponse> responses) {
    return responses
        .apply("ExtractDocument", ParDo.of(new ExtractDocumentFn()))
        .apply("FilterShadowJournal", ParDo.of(new FilterShadowJournalFn()));
  }

  static String extractRelativeDocumentPath(String docName) {
    if (docName == null || !docName.startsWith("projects/")) {
      return null;
    }
    int slashAfterProject = docName.indexOf('/', "projects/".length());
    if (slashAfterProject < 0 || !docName.startsWith("/databases/", slashAfterProject)) {
      return null;
    }
    int dbStart = slashAfterProject + "/databases/".length();
    int slashAfterDb = docName.indexOf('/', dbStart);
    if (slashAfterDb < 0 || !docName.startsWith("/documents/", slashAfterDb)) {
      return null;
    }
    return docName.substring(slashAfterDb + "/documents/".length());
  }

  static boolean isShadowJournalDocument(String docName) {
    String relativePath = extractRelativeDocumentPath(docName);
    return relativePath != null && relativePath.startsWith(SHADOW_JOURNAL_COLLECTION_ID + "/");
  }

  static class ExtractDocumentFn extends DoFn<RunQueryResponse, Document> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      RunQueryResponse resp = c.element();
      if (resp.hasDocument()) {
        c.output(resp.getDocument());
      }
    }
  }

  static class FilterShadowJournalFn extends DoFn<Document, Document> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      Document doc = c.element();
      if (!isShadowJournalDocument(doc.getName())) {
        c.output(doc);
      }
    }
  }

  public static class WriteWithHWMFn extends DoFn<Document, Void> {
    private final String destProject;
    private final String destDatabase;
    private transient FirestoreClient client;
    private transient MigrationMetrics metrics;
    private transient FirestoreSink sink;
    
    // Bundle-level buffer for pre-filter + concurrent 1-doc transactions
    private transient java.util.List<FirestoreSink.Mutation> batchBuffer;
    private static final int BATCH_SIZE = 100;

    public WriteWithHWMFn(String destProject, String destDatabase) {
      this.destProject = destProject;
      this.destDatabase = destDatabase;
    }

    @Setup
    public void setup() {
      try {
        this.client = FirestoreClient.create();
        this.metrics = new DataflowMetricsImpl("backfill");
        this.sink = new FirestoreSink(client, metrics, destProject, destDatabase);
      } catch (IOException e) {
        throw new RuntimeException("Failed to create FirestoreClient", e);
      }
    }

    @Teardown
    public void teardown() {
      if (sink != null) {
        sink.close();
      }
      if (client != null) {
        client.close();
      }
    }

    @StartBundle
    public void startBundle(StartBundleContext c) {
      this.batchBuffer = new java.util.ArrayList<>();
    }

    @ProcessElement
    public void processElement(ProcessContext c) {
      Document doc = c.element();
      com.google.protobuf.Timestamp updateTime = doc.getUpdateTime();
      com.google.cloud.Timestamp commitTime = com.google.cloud.Timestamp.ofTimeSecondsAndNanos(updateTime.getSeconds(), updateTime.getNanos());
      batchBuffer.add(new FirestoreSink.Mutation(doc.getName(), commitTime, doc));
      
      if (batchBuffer.size() >= BATCH_SIZE) {
        flushBatch();
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext c) {
      flushBatch();
    }

    private void flushBatch() {
      if (batchBuffer == null || batchBuffer.isEmpty()) {
        return;
      }
      try {
        sink.processBatch(batchBuffer);
      } finally {
        batchBuffer.clear();
      }
    }
  }
}
