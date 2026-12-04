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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.google.firestore.v1.Document;
import com.google.firestore.v1.PartitionQueryRequest;
import com.google.firestore.v1.RunQueryResponse;
import com.google.firestore.v1.StructuredQuery;
import com.google.firestore.v1.Value;
import com.google.protobuf.Timestamp;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;

public class FirestoreMigrationPipelineTest {

  private static final String SRC_PROJECT = "src-project";
  private static final String SRC_DB = "src-db";
  private static final String DOCS_PREFIX =
      "projects/" + SRC_PROJECT + "/databases/" + SRC_DB + "/documents";

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static Document doc(String relativePath, String label) {
    return Document.newBuilder()
        .setName(DOCS_PREFIX + "/" + relativePath)
        .putFields("label", Value.newBuilder().setStringValue(label).build())
        .setUpdateTime(Timestamp.newBuilder().setSeconds(1000).build())
        .build();
  }

  /**
   * Simulates Firestore v1 ListCollectionIds (root level) and PartitionQuery/RunQuery semantics.
   *
   * <p>Per Firestore v1 API rules:
   *
   * <ul>
   *   <li>Root {@code listCollections()} returns only the first path segment (root collection IDs).
   *   <li>A {@code CollectionSelector} with non-empty {@code collection_id} and {@code
   *       all_descendants=true} matches only documents whose immediate parent collection equals
   *       {@code collection_id}.
   *   <li>A kindless {@code CollectionSelector} (empty {@code collection_id}) with {@code
   *       all_descendants=true} matches every document under {@code parent} at any nesting depth,
   *       including documents under virtual/missing ancestor documents.
   * </ul>
   */
  static class SimulatedFirestoreDb implements Serializable {
    private final ArrayList<Document> documents;

    SimulatedFirestoreDb(List<Document> documents) {
      this.documents = new ArrayList<>(documents);
    }

    Iterable<String> listRootCollectionIds(String project, String database) {
      String prefix = "projects/" + project + "/databases/" + database + "/documents/";
      Set<String> rootCollections = new LinkedHashSet<>();
      for (Document d : documents) {
        if (d.getName().startsWith(prefix)) {
          String relative = d.getName().substring(prefix.length());
          String[] segments = relative.split("/");
          if (segments.length >= 2) {
            rootCollections.add(segments[0]);
          }
        }
      }
      return new ArrayList<>(rootCollections);
    }

    List<RunQueryResponse> executePartitionQuery(PartitionQueryRequest request) {
      String parent = request.getParent();
      StructuredQuery query = request.getStructuredQuery();

      if (query.getFromCount() != 1) {
        throw new IllegalArgumentException(
            "Firestore PartitionQuery requires exactly 1 CollectionSelector, got "
                + query.getFromCount());
      }
      StructuredQuery.CollectionSelector selector = query.getFrom(0);
      if (!selector.getAllDescendants()) {
        throw new IllegalArgumentException(
            "Firestore PartitionQuery requires all_descendants=true");
      }
      if (query.getOrderByCount() != 1
          || !"__name__".equals(query.getOrderBy(0).getField().getFieldPath())
          || query.getOrderBy(0).getDirection() != StructuredQuery.Direction.ASCENDING) {
        throw new IllegalArgumentException(
            "Firestore PartitionQuery requires orderBy __name__ ASCENDING");
      }
      if (request.getPartitionCount() <= 0) {
        throw new IllegalArgumentException("partition_count must be positive");
      }

      String prefix = parent + "/";
      String targetCollectionId = selector.getCollectionId();
      List<RunQueryResponse> responses = new ArrayList<>();
      for (Document d : documents) {
        if (!d.getName().startsWith(prefix)) {
          continue;
        }
        String relative = d.getName().substring(prefix.length());
        String[] segments = relative.split("/");
        if (segments.length < 2 || segments.length % 2 != 0) {
          continue;
        }
        String immediateCollectionId = segments[segments.length - 2];
        if (targetCollectionId.isEmpty() || targetCollectionId.equals(immediateCollectionId)) {
          responses.add(RunQueryResponse.newBuilder().setDocument(d).build());
        }
      }
      return responses;
    }
  }

  static class ExecuteSimulatedPartitionQueryFn
      extends DoFn<PartitionQueryRequest, RunQueryResponse> {
    private final SimulatedFirestoreDb db;

    ExecuteSimulatedPartitionQueryFn(SimulatedFirestoreDb db) {
      this.db = db;
    }

    @ProcessElement
    public void processElement(ProcessContext c) {
      for (RunQueryResponse resp : db.executePartitionQuery(c.element())) {
        c.output(resp);
      }
    }
  }

  private PCollection<Document> runBackfillScan(SimulatedFirestoreDb simulatedDb) {
    PCollection<PartitionQueryRequest> requests =
        FirestoreMigrationPipeline.createPartitionQueryRequests(pipeline, SRC_PROJECT, SRC_DB);
    PCollection<RunQueryResponse> responses =
        requests.apply("SimulatePartitionAndRunQuery", ParDo.of(new ExecuteSimulatedPartitionQueryFn(simulatedDb)));
    return FirestoreMigrationPipeline.extractAndFilterDocuments(responses);
  }

  @Test
  public void testFullDatabaseQuery_emitsSingleKindlessAllDescendantsPartitionQueryRequest() {
    PCollection<PartitionQueryRequest> requests =
        FirestoreMigrationPipeline.createPartitionQueryRequests(pipeline, SRC_PROJECT, SRC_DB);

    PAssert.that(requests)
        .satisfies(
            reqs -> {
              List<PartitionQueryRequest> list = new ArrayList<>();
              reqs.forEach(list::add);
              assertEquals(
                  "Full-database migration should emit a single kindless PartitionQueryRequest",
                  1,
                  list.size());
              PartitionQueryRequest req = list.get(0);
              assertEquals(DOCS_PREFIX, req.getParent());
              assertEquals(
                  FirestoreMigrationPipeline.DEFAULT_PARTITION_COUNT, req.getPartitionCount());
              StructuredQuery sq = req.getStructuredQuery();
              assertEquals(1, sq.getFromCount());
              assertEquals(
                  "CollectionSelector collection_id must be empty for kindless full-DB scan",
                  "",
                  sq.getFrom(0).getCollectionId());
              assertTrue(
                  "CollectionSelector all_descendants must be true",
                  sq.getFrom(0).getAllDescendants());
              assertEquals(1, sq.getOrderByCount());
              assertEquals("__name__", sq.getOrderBy(0).getField().getFieldPath());
              assertEquals(
                  StructuredQuery.Direction.ASCENDING, sq.getOrderBy(0).getDirection());
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testMultiLevelNestedSubcollections_levels1Through5_allDocumentsScanned() {
    Document level1 = doc("orgs/org1", "level1");
    Document level2 = doc("orgs/org1/depts/dept1", "level2");
    Document level3 = doc("orgs/org1/depts/dept1/teams/team1", "level3");
    Document level4 = doc("orgs/org1/depts/dept1/teams/team1/members/m1", "level4");
    Document level5 = doc("orgs/org1/depts/dept1/teams/team1/members/m1/tasks/t1", "level5");
    Document otherBranch = doc("config/global/envs/prod/flags/f1", "branch_level3");

    SimulatedFirestoreDb db =
        new SimulatedFirestoreDb(
            Arrays.asList(level1, level2, level3, level4, level5, otherBranch));

    PCollection<Document> scannedDocs = runBackfillScan(db);

    PAssert.that(scannedDocs)
        .containsInAnyOrder(level1, level2, level3, level4, level5, otherBranch);

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testVirtualParentDocuments_nestedDocsUnderMissingAncestorsAreScanned() {
    // None of ghosts/nonexistent, ghosts/nonexistent/subA/nonexistent2,
    // phantom/p1, or phantom/p1/nested/n1 exist as documents.
    Document leaf1 = doc("ghosts/nonexistent/subA/nonexistent2/subB/leaf1", "virtual_leaf_1");
    Document leaf2 = doc("ghosts/nonexistent/subA/nonexistent2/subB/leaf2", "virtual_leaf_2");
    Document leaf3 = doc("phantom/p1/nested/n1/deep/d1/leaves/leaf3", "virtual_leaf_3");

    SimulatedFirestoreDb db = new SimulatedFirestoreDb(Arrays.asList(leaf1, leaf2, leaf3));

    PCollection<Document> scannedDocs = runBackfillScan(db);

    PAssert.that(scannedDocs).containsInAnyOrder(leaf1, leaf2, leaf3);

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testSameCollectionIdAtMultipleDepths_allDocumentsScannedWithoutMissOrDuplication() {
    Document rootItem = doc("items/root1", "depth1_item");
    Document user = doc("users/u1", "depth1_user");
    Document subItem = doc("users/u1/items/sub1", "depth2_item");
    Document order = doc("users/u1/orders/o1", "depth2_order");
    Document deepItem = doc("users/u1/orders/o1/items/deep1", "depth3_item");
    Document deepNote = doc("users/u1/orders/o1/items/deep1/notes/n1", "depth4_note");

    SimulatedFirestoreDb db =
        new SimulatedFirestoreDb(
            Arrays.asList(rootItem, user, subItem, order, deepItem, deepNote));

    PCollection<Document> scannedDocs = runBackfillScan(db);

    PAssert.that(scannedDocs)
        .containsInAnyOrder(rootItem, user, subItem, order, deepItem, deepNote);

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testFilterShadowJournal_excludesRootShadowJournalOnly_preservesCustomerDocs() {
    Document rootShadowDoc = doc("_ShadowJournal/abc123hash", "internal_journal");
    Document nestedUnderRootShadow = doc("_ShadowJournal/abc123hash/sub/d1", "internal_nested");

    Document customerDocWithSubstring = doc("notes/about_ShadowJournal_backup", "customer_doc");
    Document customerSubcollectionWithSubstring =
        doc("users/u1/my_ShadowJournal_log/doc1", "customer_subcollection");
    Document customerNestedShadowCollection =
        doc("users/u1/_ShadowJournal/doc1", "customer_nested_same_name");
    Document customerRootPrefixCollection =
        doc("_ShadowJournalBackup/doc1", "customer_root_prefix");
    Document normalDeepDoc = doc("orgs/org1/depts/dept1/tasks/t1", "normal_deep");

    PCollection<Document> input =
        pipeline.apply(
            "CreateDocs",
            Create.of(
                rootShadowDoc,
                nestedUnderRootShadow,
                customerDocWithSubstring,
                customerSubcollectionWithSubstring,
                customerNestedShadowCollection,
                customerRootPrefixCollection,
                normalDeepDoc));

    PCollection<Document> filtered =
        input.apply(
            "FilterShadowJournal",
            ParDo.of(new FirestoreMigrationPipeline.FilterShadowJournalFn()));

    PAssert.that(filtered)
        .containsInAnyOrder(
            customerDocWithSubstring,
            customerSubcollectionWithSubstring,
            customerNestedShadowCollection,
            customerRootPrefixCollection,
            normalDeepDoc);

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testIsShadowJournalDocument_handlesDatabaseNamedDocuments() {
    assertTrue(
        FirestoreMigrationPipeline.isShadowJournalDocument(
            "projects/p/databases/documents/documents/_ShadowJournal/hash123"));
    assertFalse(
        FirestoreMigrationPipeline.isShadowJournalDocument(
            "projects/p/databases/documents/documents/users/u1/_ShadowJournal/doc1"));
    assertFalse(
        FirestoreMigrationPipeline.isShadowJournalDocument(
            "projects/p/databases/documents/documents/notes/about_ShadowJournal_backup"));
  }

  @Test
  public void testExtractAndFilterDocuments_ignoresHeartbeatResponsesAndFiltersShadowJournal() {
    Document deepDoc = doc("orgs/org1/depts/dept1/teams/team1/tasks/t1", "valid_deep");
    Document customerShadowSubstring = doc("users/u1/my_ShadowJournal_log/entry1", "keep_me");
    Document shadowJournalEntry = doc("_ShadowJournal/deadbeef", "skip_me");

    RunQueryResponse heartbeat = RunQueryResponse.newBuilder().build();
    RunQueryResponse r1 = RunQueryResponse.newBuilder().setDocument(deepDoc).build();
    RunQueryResponse r2 =
        RunQueryResponse.newBuilder().setDocument(customerShadowSubstring).build();
    RunQueryResponse r3 = RunQueryResponse.newBuilder().setDocument(shadowJournalEntry).build();

    PCollection<RunQueryResponse> responses =
        pipeline.apply("CreateResponses", Create.of(heartbeat, r1, r2, r3));

    PCollection<Document> output = FirestoreMigrationPipeline.extractAndFilterDocuments(responses);

    PAssert.that(output).containsInAnyOrder(deepDoc, customerShadowSubstring);

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testConfigureFirestoreOptions_setsSourceProjectAndNamedDatabase() {
    FirestoreMigrationPipeline.MigrationOptions options =
        org.apache.beam.sdk.options.PipelineOptionsFactory.fromArgs(
                "--project=dest-project",
                "--sourceProject=src-project",
                "--sourceDatabase=named-src-db",
                "--destinationProject=dest-project",
                "--destinationDatabase=named-dest-db")
            .withValidation()
            .as(FirestoreMigrationPipeline.MigrationOptions.class);

    FirestoreMigrationPipeline.configureFirestoreOptions(options);

    org.apache.beam.sdk.io.gcp.firestore.FirestoreOptions firestoreOptions =
        options.as(org.apache.beam.sdk.io.gcp.firestore.FirestoreOptions.class);
    assertEquals("src-project", firestoreOptions.getFirestoreProject());
    assertEquals("named-src-db", firestoreOptions.getFirestoreDb());
  }

  @Test
  public void testFormatJobSubmissionSummary_includesJobIdAndConsoleUrl() {
    String summary =
        FirestoreMigrationPipeline.formatJobSubmissionSummary(
            "2026-12-04_00_00_00-1234567890", "dest-proj", "us-central1");
    assertEquals(
        "Submitted Dataflow backfill job: 2026-12-04_00_00_00-1234567890"
            + System.lineSeparator()
            + "Console URL: https://console.cloud.google.com/dataflow/jobs/us-central1/2026-12-04_00_00_00-1234567890?project=dest-proj",
        summary);
  }
}
