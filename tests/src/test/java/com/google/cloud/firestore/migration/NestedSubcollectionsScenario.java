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

import com.google.cloud.firestore.DocumentReference;
import com.google.cloud.firestore.DocumentSnapshot;
import com.google.cloud.firestore.Firestore;
import java.util.HashMap;
import java.util.Map;

/**
 * Reusable end-to-end integration test scenario covering multi-level nested subcollections,
 * virtual/missing parent documents, identical collection IDs at multiple depths, and customer
 * documents containing {@code _ShadowJournal} in their path.
 *
 * <p>Designed to be invoked from {@link IntegrationTest} across all three migration phases:
 *
 * <ol>
 *   <li>{@link #setupBeforeMigration(Firestore)} — written before Dataflow backfill begins.
 *   <li>{@link #mutateDuringMigration(Firestore)} — concurrent creates/updates/deletes during
 *       backfill (tests HWM ordering and tombstones on nested paths).
 *   <li>{@link #mutateAfterMigration(Firestore)} — live-sink-only mutations after backfill ends.
 *   <li>{@link #verifyDestination(Firestore)} — asserts exact final state in destination database.
 * </ol>
 */
public final class NestedSubcollectionsScenario {

  private NestedSubcollectionsScenario() {}

  private static Map<String, Object> docData(String stage, int depth) {
    Map<String, Object> data = new HashMap<>();
    data.put("stage", stage);
    data.put("depth", (long) depth);
    data.put("timestamp", System.currentTimeMillis());
    return data;
  }

  private static DocumentReference level5Task(Firestore db, String taskId) {
    return db.collection("orgs")
        .document("org1")
        .collection("depts")
        .document("dept1")
        .collection("teams")
        .document("team1")
        .collection("members")
        .document("m1")
        .collection("tasks")
        .document(taskId);
  }

  private static DocumentReference virtualParentLeaf(Firestore db, String leafId) {
    // Intermediate documents ghosts/missing_parent and
    // ghosts/missing_parent/sub_a/missing_child are intentionally never created.
    return db.collection("ghosts")
        .document("missing_parent")
        .collection("sub_a")
        .document("missing_child")
        .collection("sub_b")
        .document(leafId);
  }

  /** Populates source database with nested subcollections prior to starting migration. */
  public static void setupBeforeMigration(Firestore srcFirestore) throws Exception {
    // 1. 5-level nested hierarchy where subcollection IDs (depts, teams, members, tasks)
    //    do NOT exist as root collections.
    srcFirestore.collection("orgs").document("org1").set(docData("setup", 1)).get();
    srcFirestore
        .collection("orgs")
        .document("org1")
        .collection("depts")
        .document("dept1")
        .set(docData("setup", 2))
        .get();
    srcFirestore
        .collection("orgs")
        .document("org1")
        .collection("depts")
        .document("dept1")
        .collection("teams")
        .document("team1")
        .set(docData("setup", 3))
        .get();
    srcFirestore
        .collection("orgs")
        .document("org1")
        .collection("depts")
        .document("dept1")
        .collection("teams")
        .document("team1")
        .collection("members")
        .document("m1")
        .set(docData("setup", 4))
        .get();
    level5Task(srcFirestore, "task_setup_static").set(docData("setup", 5)).get();
    level5Task(srcFirestore, "task_update_during").set(docData("setup", 5)).get();
    level5Task(srcFirestore, "task_delete_during").set(docData("setup_delete", 5)).get();

    // 2. Documents under virtual (non-existent) ancestor documents.
    virtualParentLeaf(srcFirestore, "leaf_setup").set(docData("setup_virtual", 3)).get();
    virtualParentLeaf(srcFirestore, "leaf_delete_during")
        .set(docData("setup_virtual_delete", 3))
        .get();

    // 3. Same collection ID ("items") appearing at depths 1, 2, and 3 with identical doc IDs.
    srcFirestore.collection("items").document("shared_id").set(docData("setup_d1", 1)).get();
    srcFirestore.collection("users").document("u1").set(docData("setup_parent", 1)).get();
    srcFirestore
        .collection("users")
        .document("u1")
        .collection("items")
        .document("shared_id")
        .set(docData("setup_d2", 2))
        .get();
    srcFirestore
        .collection("users")
        .document("u1")
        .collection("orders")
        .document("o1")
        .set(docData("setup_order", 2))
        .get();
    srcFirestore
        .collection("users")
        .document("u1")
        .collection("orders")
        .document("o1")
        .collection("items")
        .document("shared_id")
        .set(docData("setup_d3", 3))
        .get();

    // 4. Customer documents containing "_ShadowJournal" as a substring or nested collection name
    //    (must NOT be filtered out by the root _ShadowJournal filter).
    srcFirestore
        .collection("notes")
        .document("about_ShadowJournal_backup")
        .set(docData("setup_customer_substring", 1))
        .get();
    srcFirestore
        .collection("users")
        .document("u1")
        .collection("my_ShadowJournal_log")
        .document("entry1")
        .set(docData("setup_customer_subcoll", 2))
        .get();
  }

  /** Performs concurrent nested creates, updates, and deletes while Dataflow backfill runs. */
  public static void mutateDuringMigration(Firestore srcFirestore) throws Exception {
    level5Task(srcFirestore, "task_during").set(docData("during", 5)).get();
    level5Task(srcFirestore, "task_update_during").update("updatedDuring", true).get();
    level5Task(srcFirestore, "task_delete_during").delete().get();

    virtualParentLeaf(srcFirestore, "leaf_during").set(docData("during_virtual", 3)).get();
    virtualParentLeaf(srcFirestore, "leaf_delete_during").delete().get();

    // Delete parent doc users/u1 while leaving its nested subcollections intact
    // (converts users/u1 into a virtual parent mid-migration).
    srcFirestore.collection("users").document("u1").delete().get();
  }

  /** Performs live-sink-only nested creates, updates, and deletes after backfill completes. */
  public static void mutateAfterMigration(Firestore srcFirestore) throws Exception {
    level5Task(srcFirestore, "task_after").set(docData("after", 5)).get();

    level5Task(srcFirestore, "task_delete_after").set(docData("after_delete", 5)).get();
    level5Task(srcFirestore, "task_delete_after").delete().get();

    virtualParentLeaf(srcFirestore, "leaf_after").set(docData("after_virtual", 3)).get();

    srcFirestore
        .collection("users")
        .document("u1")
        .collection("orders")
        .document("o1")
        .collection("items")
        .document("shared_id")
        .update("updatedAfter", true)
        .get();
  }

  /** Asserts every nested document, virtual-parent leaf, update, and delete in destination DB. */
  public static void verifyDestination(Firestore dstFirestore) throws Exception {
    // 1. Verify all 5 levels of nested hierarchy
    assertDocExistsWithStage(dstFirestore.collection("orgs").document("org1"), "setup", 1L);
    assertDocExistsWithStage(
        dstFirestore.collection("orgs").document("org1").collection("depts").document("dept1"),
        "setup",
        2L);
    assertDocExistsWithStage(
        dstFirestore
            .collection("orgs")
            .document("org1")
            .collection("depts")
            .document("dept1")
            .collection("teams")
            .document("team1"),
        "setup",
        3L);
    assertDocExistsWithStage(
        dstFirestore
            .collection("orgs")
            .document("org1")
            .collection("depts")
            .document("dept1")
            .collection("teams")
            .document("team1")
            .collection("members")
            .document("m1"),
        "setup",
        4L);

    assertDocExistsWithStage(level5Task(dstFirestore, "task_setup_static"), "setup", 5L);

    DocumentSnapshot updatedTask = level5Task(dstFirestore, "task_update_during").get().get();
    assertTrue("Level-5 updated task should exist", updatedTask.exists());
    assertEquals(Boolean.TRUE, updatedTask.getBoolean("updatedDuring"));

    assertDocExistsWithStage(level5Task(dstFirestore, "task_during"), "during", 5L);
    assertDocExistsWithStage(level5Task(dstFirestore, "task_after"), "after", 5L);

    assertFalse(
        "Level-5 task deleted during migration should not exist",
        level5Task(dstFirestore, "task_delete_during").get().get().exists());
    assertFalse(
        "Level-5 task deleted after migration should not exist",
        level5Task(dstFirestore, "task_delete_after").get().get().exists());

    // 2. Verify virtual-parent leaves and confirm missing ancestors were not materialized
    assertFalse(
        "Virtual ancestor ghosts/missing_parent should remain absent",
        dstFirestore.collection("ghosts").document("missing_parent").get().get().exists());
    assertDocExistsWithStage(
        virtualParentLeaf(dstFirestore, "leaf_setup"), "setup_virtual", 3L);
    assertDocExistsWithStage(
        virtualParentLeaf(dstFirestore, "leaf_during"), "during_virtual", 3L);
    assertDocExistsWithStage(
        virtualParentLeaf(dstFirestore, "leaf_after"), "after_virtual", 3L);
    assertFalse(
        "Virtual leaf deleted during migration should not exist",
        virtualParentLeaf(dstFirestore, "leaf_delete_during").get().get().exists());

    // 3. Verify same collection ID ("items") at depths 1, 2, 3 and deleted parent users/u1
    assertDocExistsWithStage(
        dstFirestore.collection("items").document("shared_id"), "setup_d1", 1L);
    assertFalse(
        "Deleted parent users/u1 should not exist",
        dstFirestore.collection("users").document("u1").get().get().exists());
    assertDocExistsWithStage(
        dstFirestore.collection("users").document("u1").collection("items").document("shared_id"),
        "setup_d2",
        2L);
    assertDocExistsWithStage(
        dstFirestore.collection("users").document("u1").collection("orders").document("o1"),
        "setup_order",
        2L);
    DocumentSnapshot deepSharedItem =
        dstFirestore
            .collection("users")
            .document("u1")
            .collection("orders")
            .document("o1")
            .collection("items")
            .document("shared_id")
            .get()
            .get();
    assertTrue("Depth-3 items/shared_id should exist", deepSharedItem.exists());
    assertEquals("setup_d3", deepSharedItem.getString("stage"));
    assertEquals(Boolean.TRUE, deepSharedItem.getBoolean("updatedAfter"));

    // 4. Verify customer documents containing "_ShadowJournal" were migrated
    assertDocExistsWithStage(
        dstFirestore.collection("notes").document("about_ShadowJournal_backup"),
        "setup_customer_substring",
        1L);
    assertDocExistsWithStage(
        dstFirestore
            .collection("users")
            .document("u1")
            .collection("my_ShadowJournal_log")
            .document("entry1"),
        "setup_customer_subcoll",
        2L);
  }

  private static void assertDocExistsWithStage(
      DocumentReference ref, String expectedStage, Long expectedDepth) throws Exception {
    DocumentSnapshot snap = ref.get().get();
    assertTrue("Expected document to exist: " + ref.getPath(), snap.exists());
    assertEquals("Stage mismatch for " + ref.getPath(), expectedStage, snap.getString("stage"));
    assertEquals("Depth mismatch for " + ref.getPath(), expectedDepth, snap.getLong("depth"));
  }
}
