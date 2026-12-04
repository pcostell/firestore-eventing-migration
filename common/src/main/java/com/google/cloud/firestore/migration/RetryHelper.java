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

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.Locale;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongUnaryOperator;
import java.util.logging.Logger;

/**
 * Executes Firestore migration RPCs with generous bounded exponential backoff and status-aware
 * retry classification.
 *
 * <p>Because an unrecovered failure aborts or compromises a migration, transient and unexpected
 * backend errors ({@code ABORTED}, {@code UNAVAILABLE}, {@code DEADLINE_EXCEEDED}, {@code
 * RESOURCE_EXHAUSTED}, {@code INTERNAL}, {@code UNKNOWN}, {@code CANCELLED}, network {@link
 * IOException}, and expired-transaction {@code INVALID_ARGUMENT}) are retried generously with
 * capped exponential backoff and jitter. Permanent client/auth/configuration errors ({@code
 * PERMISSION_DENIED}, {@code UNAUTHENTICATED}, {@code NOT_FOUND}, {@code FAILED_PRECONDITION},
 * {@code ALREADY_EXISTS}, {@code UNIMPLEMENTED}, {@code OUT_OF_RANGE}, general {@code
 * INVALID_ARGUMENT}, and programming bugs) fail fast on the first attempt.
 */
public class RetryHelper {
  private static final Logger logger = Logger.getLogger(RetryHelper.class.getName());

  static final int DEFAULT_MAX_RETRIES = 15;
  static final long DEFAULT_BASE_DELAY_MS = 200;
  static final long DEFAULT_MAX_DELAY_MS = 10_000;

  @FunctionalInterface
  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  public static class RetryContext {
    private ByteString previousTransactionId;

    public ByteString getPreviousTransactionId() {
      return previousTransactionId;
    }

    public void setTransactionId(ByteString transactionId) {
      this.previousTransactionId = transactionId;
    }

    public void clearTransactionId() {
      this.previousTransactionId = null;
    }
  }

  @FunctionalInterface
  public interface RetryableTask<T> {
    T run(RetryContext context) throws Exception;
  }

  public static <T> T runWithRetries(RetryableTask<T> task, String operationName) {
    return runWithRetries(
        task,
        operationName,
        DEFAULT_MAX_RETRIES,
        DEFAULT_BASE_DELAY_MS,
        DEFAULT_MAX_DELAY_MS,
        Thread::sleep,
        RetryHelper::equalJitterDelayMs);
  }

  static <T> T runWithRetries(
      RetryableTask<T> task,
      String operationName,
      int maxRetries,
      long baseDelayMs,
      long maxDelayMs,
      Sleeper sleeper,
      LongUnaryOperator jitterFn) {
    int retries = 0;
    RetryContext context = new RetryContext();
    while (true) {
      try {
        return task.run(context);
      } catch (InterruptedException ie) {
        Thread.currentThread().interrupt();
        throw new RuntimeException("Interrupted during " + operationName, ie);
      } catch (Exception e) {
        if (isExpiredTransactionError(e)) {
          // Do not reuse an expired or invalid transaction handle on subsequent retries.
          context.clearTransactionId();
        }

        if (!isRetryable(e)) {
          logger.severe(
              "Non-retryable error in "
                  + operationName
                  + " (Class: "
                  + e.getClass().getName()
                  + ", Msg: "
                  + e.getMessage()
                  + "). Failing fast.");
          throw wrapRuntime(e);
        }

        if (retries >= maxRetries) {
          logger.severe(
              "Operation "
                  + operationName
                  + " failed permanently after exhausting all "
                  + maxRetries
                  + " retries. Error: "
                  + e.getMessage());
          throw wrapRuntime(e);
        }

        retries++;
        long rawDelay = computeUncappedBackoffMs(baseDelayMs, maxDelayMs, retries);
        long delay = Math.max(0L, jitterFn.applyAsLong(rawDelay));
        logger.warning(
            "Transient error in "
                + operationName
                + " (Class: "
                + e.getClass().getName()
                + ", Msg: "
                + e.getMessage()
                + "). Retrying "
                + retries
                + "/"
                + maxRetries
                + " in "
                + delay
                + " ms...");
        try {
          if (delay > 0) {
            sleeper.sleep(delay);
          }
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw new RuntimeException("Interrupted during retry backoff for " + operationName, ie);
        }
      }
    }
  }

  static boolean isRetryable(Throwable t) {
    Throwable current = t;
    while (current != null) {
      if (current instanceof InterruptedException) {
        return false;
      }
      if (current instanceof ApiException) {
        ApiException apiEx = (ApiException) current;
        StatusCode.Code code =
            apiEx.getStatusCode() != null ? apiEx.getStatusCode().getCode() : StatusCode.Code.UNKNOWN;
        return isRetryableStatusCode(code, apiEx.getMessage());
      }
      if (current instanceof StatusRuntimeException) {
        StatusRuntimeException sre = (StatusRuntimeException) current;
        Status.Code code = sre.getStatus() != null ? sre.getStatus().getCode() : Status.Code.UNKNOWN;
        return isRetryableGrpcCode(code, sre.getMessage());
      }
      if (current instanceof IOException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  static boolean isExpiredTransactionError(Throwable t) {
    Throwable current = t;
    while (current != null) {
      if (current instanceof ApiException) {
        ApiException apiEx = (ApiException) current;
        StatusCode.Code code =
            apiEx.getStatusCode() != null ? apiEx.getStatusCode().getCode() : null;
        if (code == StatusCode.Code.INVALID_ARGUMENT
            && isExpiredTransactionMessage(apiEx.getMessage())) {
          return true;
        }
      } else if (current instanceof StatusRuntimeException) {
        StatusRuntimeException sre = (StatusRuntimeException) current;
        Status.Code code = sre.getStatus() != null ? sre.getStatus().getCode() : null;
        if (code == Status.Code.INVALID_ARGUMENT
            && isExpiredTransactionMessage(sre.getMessage())) {
          return true;
        }
      }
      current = current.getCause();
    }
    return false;
  }

  private static boolean isRetryableStatusCode(StatusCode.Code code, String message) {
    switch (code) {
      case ABORTED:
      case UNAVAILABLE:
      case DEADLINE_EXCEEDED:
      case RESOURCE_EXHAUSTED:
      case INTERNAL:
      case UNKNOWN:
      case CANCELLED:
        return true;
      case INVALID_ARGUMENT:
        return isExpiredTransactionMessage(message);
      default:
        return false;
    }
  }

  private static boolean isRetryableGrpcCode(Status.Code code, String message) {
    switch (code) {
      case ABORTED:
      case UNAVAILABLE:
      case DEADLINE_EXCEEDED:
      case RESOURCE_EXHAUSTED:
      case INTERNAL:
      case UNKNOWN:
      case CANCELLED:
        return true;
      case INVALID_ARGUMENT:
        return isExpiredTransactionMessage(message);
      default:
        return false;
    }
  }

  private static boolean isExpiredTransactionMessage(String message) {
    if (message == null) {
      return false;
    }
    String lower = message.toLowerCase(Locale.ROOT);
    return lower.contains("transaction")
        && (lower.contains("expired")
            || lower.contains("no longer valid")
            || lower.contains("invalid")
            || lower.contains("not found")
            || lower.contains("closed"));
  }

  private static long computeUncappedBackoffMs(long baseDelayMs, long maxDelayMs, int attempt) {
    int shift = Math.min(attempt - 1, 20);
    long multiplied = baseDelayMs * (1L << shift);
    if (multiplied <= 0 || multiplied > maxDelayMs) {
      return maxDelayMs;
    }
    return multiplied;
  }

  private static long equalJitterDelayMs(long cappedDelayMs) {
    if (cappedDelayMs <= 1) {
      return cappedDelayMs;
    }
    long half = cappedDelayMs / 2;
    return half + ThreadLocalRandom.current().nextLong(cappedDelayMs - half + 1);
  }

  private static RuntimeException wrapRuntime(Exception e) {
    return e instanceof RuntimeException ? (RuntimeException) e : new RuntimeException(e);
  }
}
