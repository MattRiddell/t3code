import { SourceControlProviderKind } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";

import * as SourceControlRateLimit from "./SourceControlRateLimit.ts";

const github = { provider: SourceControlProviderKind.make("github"), host: "github.com" };

it("parses Retry-After seconds and HTTP dates", () => {
  assert.equal(SourceControlRateLimit.retryAtFromHeader("120", 1_000), 121_000);
  assert.equal(
    SourceControlRateLimit.retryAtFromHeader("Thu, 01 Jan 1970 00:02:01 GMT", 1_000),
    121_000,
  );
  assert.isUndefined(SourceControlRateLimit.retryAtFromHeader("0", 1_000));
  assert.isUndefined(SourceControlRateLimit.retryAtFromHeader("later", 1_000));
});

it.effect("lets an interactive request through without clearing an active pause", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(1_000);
    const limits = yield* SourceControlRateLimit.SourceControlRateLimit;
    const lease = yield* limits.check(github);
    yield* limits.recordRateLimit({ ...github, lease, retryAt: 121_000 });

    const interactiveLease = yield* limits.check(github, { allowPaused: true });
    yield* limits.recordSuccess({ ...github, lease: interactiveLease });

    assert.equal(interactiveLease, 1);
    const paused = yield* Effect.flip(limits.check(github));
    assert.equal(paused.retryAt, 121_000);
    assert.equal(
      paused.detail,
      "github requests to github.com are paused due to a rate limit. Retry at 1970-01-01T00:02:01.000Z.",
    );

    yield* limits.recordRateLimit({ ...github, lease: interactiveLease, retryAt: 61_000 });
    assert.equal((yield* Effect.flip(limits.check(github))).retryAt, 121_000);
  }).pipe(Effect.provide(SourceControlRateLimit.layer)),
);

it.effect("does not let an older success clear a concurrent pause", () =>
  Effect.gen(function* () {
    const limits = yield* SourceControlRateLimit.SourceControlRateLimit;
    const firstLease = yield* limits.check(github);
    const concurrentLease = yield* limits.check(github);

    yield* limits.recordRateLimit({ ...github, lease: firstLease });
    yield* limits.recordSuccess({ ...github, lease: concurrentLease });

    assert.equal((yield* Effect.flip(limits.check(github))).retryAt, 30_000);
  }).pipe(Effect.provide(SourceControlRateLimit.layer)),
);

it("anchors scheduled-poll batches to the tick boundary's collect window", () => {
  const tick = 580_000;
  const delay = SourceControlRateLimit.scheduledPollBatchDelayMs;
  // Inside the collect window: wait for its end.
  assert.strictEqual(delay(2 * tick, 5_000), 25_000);
  assert.strictEqual(delay(2 * tick + 3_000, 5_000), 22_000);
  assert.strictEqual(delay(2 * tick + 24_999, 5_000), 1);
  // Past it: the caller's own window.
  assert.strictEqual(delay(2 * tick + 25_000, 5_000), 5_000);
  assert.strictEqual(delay(2 * tick + 300_000, 2_000), 2_000);
  // A window that would cross the next boundary waits for that boundary's collect window.
  assert.strictEqual(delay(3 * tick - 2_000, 5_000), 27_000);
  assert.strictEqual(delay(3 * tick - 5_000, 5_000), 5_000);
  // Boundary documents go out one tick apart; a tick plus the response margin is ten minutes.
  assert.strictEqual(3 * tick + delay(3 * tick, 5_000) - (2 * tick + delay(2 * tick, 5_000)), tick);
  assert.strictEqual(Duration.toMillis(SourceControlRateLimit.SCHEDULED_POLL_TICK), tick);
  assert.isAtMost(
    tick + Duration.toMillis(SourceControlRateLimit.SCHEDULED_POLL_RESPONSE_MARGIN),
    600_000,
  );
  assert.isAtMost(Math.ceil(86_400_000 / tick), 150);
});

it("numbers ticks and their collect windows from the wall clock", () => {
  const tick = 580_000;
  assert.strictEqual(SourceControlRateLimit.scheduledPollTickOf(2 * tick - 1), 1);
  assert.strictEqual(SourceControlRateLimit.scheduledPollTickOf(2 * tick), 2);
  assert.isTrue(SourceControlRateLimit.inScheduledPollCollectWindow(2 * tick + 24_999));
  assert.isFalse(SourceControlRateLimit.inScheduledPollCollectWindow(2 * tick + 25_000));
  assert.isFalse(SourceControlRateLimit.inScheduledPollCollectWindow(2 * tick - 1));
});
