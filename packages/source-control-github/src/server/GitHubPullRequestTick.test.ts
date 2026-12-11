import { assert, describe, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import { HttpClient, HttpClientResponse } from "effect/http";
import * as TestClock from "effect/testing/TestClock";
import * as SourceControlRateLimit from "@t3tools/source-control-core/server/SourceControlRateLimit";
import * as GitHubAppSignIn from "./GitHubAppSignIn.ts";
import * as GitHubCredentials from "./GitHubCredentials.ts";
import * as GitHubPullRequestTick from "./GitHubPullRequestTick.ts";
import * as GitHubQuota from "./GitHubQuota.ts";
import * as GitHubRequestPolicy from "./GitHubRequestPolicy.ts";

const TICK_MS = 580_000;
const COLLECT_MS = 25_000;
const TEN_MINUTES_MS = 600_000;

const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

type Lookup = Readonly<Record<string, unknown>>;

interface Sent {
  readonly atMs: number;
  readonly lookups: ReadonlyArray<Lookup>;
}

/** One slice's answer: a repository value, or a NOT_FOUND error on that slice's pull request. */
type Answer = unknown | { readonly notFound: true };

const isNotFound = (answer: Answer): answer is { readonly notFound: true } =>
  typeof answer === "object" && answer !== null && "notFound" in answer;

const summaryNode = (number: number, checks: string) => ({
  number,
  title: `Pull request ${number}`,
  url: `https://github.com/acme/web/pull/${number}`,
  state: "OPEN",
  isDraft: false,
  mergeable: "MERGEABLE",
  reviewDecision: null,
  additions: 1,
  deletions: 1,
  changedFiles: 1,
  updatedAt: "2026-12-01T00:00:00.000Z",
  mergedAt: null,
  closedAt: null,
  headRefName: `feat/${number}`,
  baseRefName: "main",
  author: null,
  latestReviews: { nodes: [] },
  commits: { nodes: [{ commit: { statusCheckRollup: { state: checks } } }] },
});

const headNode = (number: number, head: string) => ({
  number,
  title: `Pull request ${number}`,
  url: `https://github.com/acme/web/pull/${number}`,
  baseRefName: "main",
  headRefName: head,
  headRefOid: "abc123",
  state: "OPEN",
  isDraft: false,
  mergedAt: null,
  closedAt: null,
  updatedAt: "2026-12-01T00:00:00.000Z",
  isCrossRepository: false,
  headRepository: { name: "web", nameWithOwner: "acme/web" },
  headRepositoryOwner: { __typename: "User", login: "acme" },
});

/** Answers each slice from `respond` at the instant GitHub reads it, then waits `responseDelayMs`. */
const harness = (input: {
  readonly respond: (lookup: Lookup, atMs: number) => Answer;
  readonly responseDelayMs?: number;
  readonly status?: number;
  readonly statusAt?: (atMs: number) => number | undefined;
}) => {
  const sent: Array<Sent> = [];
  const http = HttpClient.make((request) =>
    Effect.gen(function* () {
      const atMs = yield* Clock.currentTimeMillis;
      const body =
        request.body._tag === "Uint8Array"
          ? (JSON.parse(new TextDecoder().decode(request.body.body)) as {
              readonly variables: Readonly<Record<string, unknown>>;
            })
          : { variables: {} };
      const prefixes = [
        ...new Set(Object.keys(body.variables).flatMap((key) => /^_\d+_/.exec(key) ?? [])),
      ];
      const lookups = prefixes.map((prefix) =>
        Object.fromEntries(
          Object.entries(body.variables)
            .filter(([key]) => key.startsWith(prefix))
            .map(([key, value]) => [key.slice(prefix.length), value]),
        ),
      );
      sent.push({ atMs, lookups });
      const answers = lookups.map((lookup) => input.respond(lookup, atMs));
      if (input.responseDelayMs !== undefined) yield* Effect.sleep(input.responseDelayMs);
      const data = Object.fromEntries(
        answers.map((answer, index) => [
          `${prefixes[index]}repository`,
          isNotFound(answer) ? { pullRequest: null } : answer,
        ]),
      );
      const errors = answers.flatMap((answer, index) =>
        isNotFound(answer)
          ? [
              {
                type: "NOT_FOUND",
                path: [`${prefixes[index]}repository`, "pullRequest"],
                message: "Could not resolve to a PullRequest.",
              },
            ]
          : [],
      );
      const status = input.statusAt?.(atMs) ?? input.status;
      const response =
        status !== undefined && status >= 400
          ? new Response("bad gateway", { status })
          : new Response(encodeJson(errors.length === 0 ? { data } : { data, errors }), {
              headers: { "content-type": "application/json" },
            });
      return HttpClientResponse.fromWeb(request, response);
    }),
  );
  const appSignedOut = Layer.mock(GitHubAppSignIn.GitHubAppSignIn)({
    enabled: false,
    token: () => Effect.succeedNone,
    invalidate: () => Effect.void,
  });
  const policy = GitHubRequestPolicy.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.succeed(GitHubCredentials.GitHubCredentials, {
          get: (host) =>
            Effect.succeed({
              host,
              token: Redacted.make("token"),
              source: "gh" as const,
              fingerprint: `${host}:token`,
            }),
          saved: () => Effect.succeedNone,
          fingerprint: (host, token) => Effect.succeed(`${host}:${token}`),
          invalidate: () => Effect.void,
        }),
        GitHubQuota.layer,
        SourceControlRateLimit.layer,
        appSignedOut,
      ),
    ),
  );
  const layer = GitHubPullRequestTick.layer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(appSignedOut, policy, Layer.succeed(HttpClient.HttpClient, http)),
    ),
  );
  return { layer, sent };
};

const poll = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.provideService(effect, SourceControlRateLimit.ScheduledPoll, true);

const summaryOf = (number: number, repository = "web") => ({
  host: "github.com",
  owner: "acme",
  name: repository,
  number,
  stacks: false,
});

const headOf = (head: string, repository = "web") => ({
  host: "github.com",
  owner: "acme",
  name: repository,
  head,
  states: ["OPEN" as const],
  first: 1,
});

const answerFor = (lookup: Lookup): Answer =>
  lookup.withHead === true
    ? { pullRequests: { nodes: [headNode(1, String(lookup.head))] } }
    : { pullRequest: summaryNode(Number(lookup.number), "SUCCESS") };

describe("GitHubPullRequestTick badge lag", () => {
  const checksOf = (summary: GitHubPullRequestTick.TickSummary | null) =>
    summary?.commits.nodes?.[0]?.commit.statusCheckRollup?.state;

  /**
   * A poll wakes at every tick boundary, as backgroundPullRequestPoll does, and reads a tracked
   * pull request's summary. Its checks turn green at `changeAtMs`. Returns the time from the
   * change to the first poll that shows it, with GitHub reading each document when it arrives
   * and answering `responseDelayMs` later.
   */
  const badgeLag = Effect.fn("badgeLag")(function* (changeAtMs: number, responseDelayMs: number) {
    const { layer, sent } = harness({
      respond: (lookup, atMs) => ({
        pullRequest: summaryNode(Number(lookup.number), atMs >= changeAtMs ? "SUCCESS" : "PENDING"),
      }),
      responseDelayMs,
    });
    return yield* Effect.gen(function* () {
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const seen: Array<{ readonly atMs: number; readonly checks: unknown }> = [];
      const loop = yield* Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* Effect.sleep((Math.floor(now / TICK_MS) + 1) * TICK_MS - now);
        const summary = yield* poll(tick.summary(summaryOf(7)));
        seen.push({ atMs: yield* Clock.currentTimeMillis, checks: checksOf(summary) });
      }).pipe(Effect.forever, Effect.forkChild);
      // In steps, so each wake-up's follow-on sleeps are scheduled before the clock passes them.
      for (let step = 0; step < (5 * TICK_MS) / 1_000; step++) yield* TestClock.adjust(1_000);
      yield* Fiber.interrupt(loop);
      const shown = seen.find(({ atMs, checks }) => atMs >= changeAtMs && checks === "SUCCESS");
      assert.isDefined(shown);
      // One document per boundary, sent at the end of its collect window.
      assert.deepStrictEqual(
        sent.map(({ atMs }) => atMs % TICK_MS),
        sent.map(() => COLLECT_MS),
      );
      return shown!.atMs - changeAtMs;
    }).pipe(Effect.provide(layer));
  });

  const RESPONSE_MARGIN_MS = 20_000;
  // Snapshots are taken at k * TICK_MS + COLLECT_MS.
  const changes = [
    ["just after a document was read", TICK_MS + COLLECT_MS + 1],
    ["mid-tick", TICK_MS + 300_000],
    ["just before a document is read", 2 * TICK_MS + COLLECT_MS - 1],
  ] as const;

  it.effect.each(changes)(
    "shows a check change %s within ten minutes, with collection and response delay",
    ([, changeAtMs]) =>
      Effect.gen(function* () {
        const lag = yield* badgeLag(changeAtMs, RESPONSE_MARGIN_MS);
        assert.isAtMost(lag, TEN_MINUTES_MS);
      }),
  );

  it.effect("puts the worst case one tick plus the response delay after the change", () =>
    Effect.gen(function* () {
      const lag = yield* badgeLag(TICK_MS + COLLECT_MS + 1, RESPONSE_MARGIN_MS);
      assert.strictEqual(lag, TICK_MS + RESPONSE_MARGIN_MS - 1);
    }),
  );

  it.effect("says NO: a response slower than the margin breaks the ten-minute badge lag", () =>
    Effect.gen(function* () {
      const lag = yield* badgeLag(TICK_MS + COLLECT_MS + 1, RESPONSE_MARGIN_MS + 2_000);
      assert.isAbove(lag, TEN_MINUTES_MS);
    }),
  );
});

describe("GitHubPullRequestTick documents", () => {
  it.effect(
    "carries every head and summary of a poll, across repositories, in one document",
    () => {
      const { layer, sent } = harness({ respond: answerFor });
      return Effect.gen(function* () {
        yield* TestClock.setTime(TICK_MS + 1_000);
        const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
        const reads = yield* Effect.all(
          [
            poll(tick.head(headOf("feat/a"))),
            poll(tick.head(headOf("feat/b", "api"))),
            poll(tick.summary(summaryOf(7))),
            poll(tick.summary(summaryOf(9, "api"))),
          ],
          { concurrency: "unbounded" },
        ).pipe(Effect.forkChild);
        yield* TestClock.adjust(COLLECT_MS);
        const [a, b, seven, nine] = yield* Fiber.join(reads);
        assert.strictEqual(sent.length, 1);
        assert.strictEqual(sent[0]!.lookups.length, 4);
        assert.strictEqual((a?.[0] as { headRefName: string } | undefined)?.headRefName, "feat/a");
        assert.strictEqual((b?.[0] as { headRefName: string } | undefined)?.headRefName, "feat/b");
        assert.strictEqual(seven?.number, 7);
        assert.strictEqual(nine?.number, 9);
        // Later in the tick every caller, polled or not, reads the tick's answer.
        yield* TestClock.adjust(300_000);
        yield* tick.head(headOf("feat/a"));
        yield* poll(tick.summary(summaryOf(9, "api")));
        assert.strictEqual(sent.length, 1);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect("carries last tick's slices along, so their later reads cost nothing", () => {
    const { layer, sent } = harness({ respond: answerFor });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* Effect.all(
        [poll(tick.head(headOf("feat/a"))), poll(tick.summary(summaryOf(7)))],
        { concurrency: "unbounded" },
      ).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(first);
      yield* TestClock.setTime(2 * TICK_MS);
      const second = yield* poll(tick.head(headOf("feat/a"))).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(second);
      assert.strictEqual(sent.length, 2);
      assert.strictEqual(sent[1]!.lookups.length, 2);
      yield* TestClock.adjust(200_000);
      const seven = yield* tick.summary(summaryOf(7));
      assert.strictEqual(seven?.number, 7);
      assert.strictEqual(sent.length, 2);
    }).pipe(Effect.provide(layer));
  });

  it.effect("says NO to riding along for a slice nobody wanted for three ticks", () => {
    const { layer, sent } = harness({ respond: answerFor });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* Effect.all(
        [poll(tick.head(headOf("feat/a"))), poll(tick.summary(summaryOf(7)))],
        { concurrency: "unbounded" },
      ).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(first);
      yield* TestClock.setTime((2 + GitHubPullRequestTick.TRACKED_TICKS) * TICK_MS);
      const later = yield* poll(tick.head(headOf("feat/a"))).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(later);
      assert.strictEqual(sent.length, 2);
      assert.strictEqual(sent[1]!.lookups.length, 1);
    }).pipe(Effect.provide(layer));
  });

  it.effect("answers a read outside a poll from last tick during the collect window", () => {
    const { layer, sent } = harness({ respond: answerFor });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* poll(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(first);
      // This tick's poll for the group has started and is collecting.
      yield* TestClock.setTime(2 * TICK_MS);
      const second = yield* poll(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
      yield* TestClock.setTime(2 * TICK_MS + 5_000);
      const seven = yield* tick.summary(summaryOf(7));
      assert.strictEqual(seven?.number, 7);
      assert.strictEqual(sent.length, 1);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(second);
      assert.strictEqual(sent.length, 2);
    }).pipe(Effect.provide(layer));
  });

  it.effect("says NO to a boundary read reusing last tick when the group has not polled", () => {
    const changeAtMs = TICK_MS + COLLECT_MS + 1_000;
    const { layer, sent } = harness({
      respond: (lookup, atMs) => ({
        pullRequest: summaryNode(Number(lookup.number), atMs >= changeAtMs ? "SUCCESS" : "PENDING"),
      }),
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* poll(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(first);
      // The group's last poll; checks change just after it. One read 10 s into each later tick,
      // inside the collect window, refreshes the group and shows the change at the first.
      const states: Array<string | undefined> = [];
      for (const atMs of [2 * TICK_MS + 10_000, 3 * TICK_MS + 10_000]) {
        yield* TestClock.setTime(atMs);
        const read = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
        yield* TestClock.adjust(COLLECT_MS);
        const seven = yield* Fiber.join(read);
        states.push(seven?.commits.nodes?.[0]?.commit.statusCheckRollup?.state);
      }
      assert.deepStrictEqual(states, ["SUCCESS", "SUCCESS"]);
      assert.strictEqual(sent.length, 3);
    }).pipe(Effect.provide(layer));
  });

  it.effect("says NO to a boundary read reusing an answer older than a poll's lag", () => {
    const changeAtMs = TICK_MS + 2_000;
    const { layer, sent } = harness({
      respond: (lookup, atMs) => ({
        pullRequest: summaryNode(Number(lookup.number), atMs >= changeAtMs ? "SUCCESS" : "PENDING"),
      }),
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      // The group's poll has started, so a read 1 s into the tick sends its own document.
      const first = yield* poll(tick.summary(summaryOf(8))).pipe(Effect.forkChild);
      yield* TestClock.adjust("1 second");
      const early = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      const pending = yield* Fiber.join(early);
      assert.strictEqual(pending?.commits.nodes?.[0]?.commit.statusCheckRollup?.state, "PENDING");
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(first);
      // 24 s into the next tick, after its poll started: last tick's answer is over 600 s old.
      yield* TestClock.setTime(2 * TICK_MS);
      const second = yield* poll(tick.summary(summaryOf(8))).pipe(Effect.forkChild);
      yield* TestClock.setTime(2 * TICK_MS + 24_000);
      const read = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      const seven = yield* Fiber.join(read);
      assert.strictEqual(seven?.commits.nodes?.[0]?.commit.statusCheckRollup?.state, "SUCCESS");
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(second);
      assert.strictEqual(sent.length, 4);
    }).pipe(Effect.provide(layer));
  });

  it.effect("urgent read mid-tick reuses last tick, no document", () => {
    const { layer, sent } = harness({ respond: answerFor });
    return Effect.gen(function* () {
      // Last tick's tick document lands late in that tick, as a rider's answer would.
      yield* TestClock.setTime(2 * TICK_MS - 10_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* Effect.all(
        [poll(tick.head(headOf("feat/a"))), poll(tick.summary(summaryOf(7)))],
        { concurrency: "unbounded" },
      ).pipe(Effect.forkChild);
      yield* TestClock.adjust("5 seconds");
      yield* Fiber.join(first);
      // Past the collect window, this tick's poll for the group has started and is still collecting.
      yield* TestClock.setTime(2 * TICK_MS + COLLECT_MS + 5_000);
      const second = yield* poll(tick.summary(summaryOf(8))).pipe(Effect.forkChild);
      yield* TestClock.adjust("1 second");
      const [a, seven] = yield* Effect.all(
        [tick.head(headOf("feat/a")), tick.summary(summaryOf(7))],
        { concurrency: "unbounded" },
      );
      assert.strictEqual((a?.[0] as { headRefName: string } | undefined)?.headRefName, "feat/a");
      assert.strictEqual(seven?.number, 7);
      assert.strictEqual(sent.length, 1);
      // The poll's own document carries both as riders.
      yield* TestClock.adjust("5 seconds");
      yield* Fiber.join(second);
      assert.strictEqual(sent.length, 2);
    }).pipe(Effect.provide(layer));
  });

  it.effect(
    "says NO to reusing last tick's poll answer when the group has not polled this tick",
    () => {
      const changeAtMs = TICK_MS + COLLECT_MS + 1_000;
      const { layer, sent } = harness({
        respond: (lookup, atMs) => ({
          pullRequest: summaryNode(
            Number(lookup.number),
            atMs >= changeAtMs ? "SUCCESS" : "PENDING",
          ),
        }),
      });
      return Effect.gen(function* () {
        yield* TestClock.setTime(TICK_MS);
        const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
        const first = yield* poll(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
        yield* TestClock.adjust(COLLECT_MS);
        yield* Fiber.join(first);
        // The group's last poll; checks change just after it. One read 30 s into each later tick
        // must show the change at the first of them.
        const states: Array<string | undefined> = [];
        for (const atMs of [2 * TICK_MS + 30_000, 3 * TICK_MS + 30_000]) {
          yield* TestClock.setTime(atMs);
          const read = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
          yield* TestClock.adjust("50 millis");
          const seven = yield* Fiber.join(read);
          states.push(seven?.commits.nodes?.[0]?.commit.statusCheckRollup?.state);
        }
        assert.deepStrictEqual(states, ["SUCCESS", "SUCCESS"]);
        assert.strictEqual(sent.length, 3);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect("says NO to an answer two ticks old for a read outside a poll", () => {
    const { layer, sent } = harness({ respond: answerFor });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* poll(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(first);
      yield* TestClock.setTime(3 * TICK_MS + COLLECT_MS + 5_000);
      const read = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      yield* Fiber.join(read);
      assert.strictEqual(sent.length, 2);
    }).pipe(Effect.provide(layer));
  });

  it.effect("says NO to reusing last tick's answer older than a poll's lag", () => {
    const changeAtMs = 2 * TICK_MS;
    const { layer, sent } = harness({
      respond: (lookup, atMs) => ({
        pullRequest: summaryNode(Number(lookup.number), atMs >= changeAtMs ? "SUCCESS" : "PENDING"),
      }),
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* poll(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(first);
      // Still last tick's answer by tick number, but over 600 s old: no poll ran this tick.
      yield* TestClock.setTime(3 * TICK_MS - 1);
      const read = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      const seven = yield* Fiber.join(read);
      assert.strictEqual(sent.length, 2);
      assert.strictEqual(seven?.commits.nodes?.[0]?.commit.statusCheckRollup?.state, "SUCCESS");
    }).pipe(Effect.provide(layer));
  });

  it.effect("says NO to reuse after a scheduled poll served from this tick's cache", () => {
    const { layer, sent } = harness({ respond: answerFor });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const seven = yield* poll(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
      const eight = yield* poll(tick.summary(summaryOf(8))).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(seven);
      yield* Fiber.join(eight);
      assert.strictEqual(sent.length, 1);
      // A read outside a poll refreshes 7 this tick; the group has queued no poll yet.
      yield* TestClock.setTime(2 * TICK_MS + 1_000);
      const urgent = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
      yield* TestClock.adjust("1 second");
      yield* Fiber.join(urgent);
      assert.strictEqual(sent.length, 2);
      // The poll's read of 7 is served from this tick's cache and sends nothing.
      yield* poll(tick.summary(summaryOf(7)));
      assert.strictEqual(sent.length, 2);
      // So a read of 8 outside the poll sends its own document, not last tick's answer.
      const read = yield* tick.summary(summaryOf(8)).pipe(Effect.forkChild);
      yield* TestClock.adjust("1 second");
      const answer = yield* Fiber.join(read);
      assert.strictEqual(answer?.number, 8);
      assert.strictEqual(sent.length, 3);
      assert.deepStrictEqual(
        sent[2]!.lookups.map((lookup) => Number(lookup.number)),
        [8],
      );
    }).pipe(Effect.provide(layer));
  });

  it.effect("measures an answer's age from when its document was sent, not answered", () => {
    const changeAtMs = TICK_MS + 2_000;
    const { layer, sent } = harness({
      respond: (lookup, atMs) => ({
        pullRequest: summaryNode(Number(lookup.number), atMs >= changeAtMs ? "SUCCESS" : "PENDING"),
      }),
      responseDelayMs: 30_000,
    });
    const stateOf = (summary: GitHubPullRequestTick.TickSummary | null) =>
      summary?.commits.nodes?.[0]?.commit.statusCheckRollup?.state;
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS + 1_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
      yield* TestClock.adjust("31 seconds");
      assert.strictEqual(stateOf(yield* Fiber.join(first)), "PENDING");
      const sentAtMs = sent[0]!.atMs;
      // The group's poll has started this tick and is still collecting.
      yield* TestClock.setTime(2 * TICK_MS);
      const polled = yield* poll(tick.summary(summaryOf(8))).pipe(Effect.forkChild);
      // 599 s after the document was sent: reused, no document.
      yield* TestClock.setTime(sentAtMs + 599_000);
      const reused = yield* tick.summary(summaryOf(7));
      assert.strictEqual(stateOf(reused), "PENDING");
      assert.strictEqual(sent.length, 1);
      // 601 s after it was sent, though only 571 s after it was answered: a fresh document.
      yield* TestClock.setTime(sentAtMs + 601_000);
      const read = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
      yield* TestClock.adjust("31 seconds");
      assert.strictEqual(stateOf(yield* Fiber.join(read)), "SUCCESS");
      assert.strictEqual(sent[1]!.atMs, sentAtMs + 601_050);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(polled);
    }).pipe(Effect.provide(layer));
  });

  it.effect("says NO to reusing last tick's answer no tick document sent", () => {
    const changeAtMs = TICK_MS + 31_000;
    const { layer, sent } = harness({
      respond: (lookup, atMs) => ({
        pullRequest: summaryNode(Number(lookup.number), atMs >= changeAtMs ? "SUCCESS" : "PENDING"),
      }),
    });
    return Effect.gen(function* () {
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      // A group with no scheduled poll: one read 30 s into each tick. Checks change just after
      // the first read's document; the next tick's read must show it.
      const states: Array<string | undefined> = [];
      for (const atMs of [TICK_MS + 30_000, 2 * TICK_MS + 30_000]) {
        yield* TestClock.setTime(atMs);
        const read = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
        yield* TestClock.adjust("50 millis");
        const seven = yield* Fiber.join(read);
        states.push(seven?.commits.nodes?.[0]?.commit.statusCheckRollup?.state);
      }
      assert.deepStrictEqual(states, ["PENDING", "SUCCESS"]);
      assert.strictEqual(sent.length, 2);
    }).pipe(Effect.provide(layer));
  });

  it.effect("says NO to reusing last tick's failure for a read outside a poll", () => {
    const { layer, sent } = harness({
      respond: (lookup) => (lookup.number === 404 ? { notFound: true } : answerFor(lookup)),
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* Effect.all(
        [Effect.exit(poll(tick.summary(summaryOf(404)))), poll(tick.summary(summaryOf(7)))],
        { concurrency: "unbounded" },
      ).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      yield* Fiber.join(first);
      yield* TestClock.setTime(2 * TICK_MS + COLLECT_MS + 5_000);
      const read = yield* Effect.exit(tick.summary(summaryOf(404))).pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      yield* Fiber.join(read);
      assert.strictEqual(sent.length, 2);
    }).pipe(Effect.provide(layer));
  });

  it.effect("says NO to reusing last tick's answer after this tick's poll document failed", () => {
    const { layer, sent } = harness({
      respond: (lookup, atMs) => ({
        pullRequest: summaryNode(
          Number(lookup.number),
          atMs >= 2 * TICK_MS ? "SUCCESS" : "PENDING",
        ),
      }),
      // This tick's scheduled document fails whole; GitHub has recovered by the urgent read.
      statusAt: (atMs) =>
        atMs >= 2 * TICK_MS && atMs < 2 * TICK_MS + COLLECT_MS + 2_000 ? 502 : undefined,
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(2 * TICK_MS - 10_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* poll(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
      yield* TestClock.adjust("5 seconds");
      yield* Fiber.join(first);
      yield* TestClock.setTime(2 * TICK_MS + 1_000);
      const failed = yield* Effect.exit(poll(tick.summary(summaryOf(8)))).pipe(Effect.forkChild);
      yield* TestClock.adjust(COLLECT_MS);
      assert.isTrue(Exit.isFailure(yield* Fiber.join(failed)));
      const before = sent.length;
      yield* TestClock.setTime(2 * TICK_MS + COLLECT_MS + 5_000);
      const read = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
      yield* TestClock.adjust("1 second");
      const seven = yield* Fiber.join(read);
      assert.strictEqual(seven?.commits.nodes?.[0]?.commit.statusCheckRollup?.state, "SUCCESS");
      assert.strictEqual(sent.length, before + 1);
    }).pipe(Effect.provide(layer));
  });

  it.effect("keeps a newer poll's mark when an older poll document fails", () => {
    const { layer, sent } = harness({
      respond: answerFor,
      responseDelayMs: 2_000,
      // Only the older document, sent at the boundary's collect window, fails.
      statusAt: (atMs) => (atMs === 2 * TICK_MS + COLLECT_MS ? 502 : undefined),
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS + 1_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* poll(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
      yield* TestClock.adjust("30 seconds");
      yield* Fiber.join(first);
      yield* TestClock.setTime(2 * TICK_MS + 1_000);
      const older = yield* Effect.exit(poll(tick.summary(summaryOf(8)))).pipe(Effect.forkChild);
      // The older document is in flight when a newer poll queues its own and marks the group.
      yield* TestClock.setTime(2 * TICK_MS + COLLECT_MS + 1_000);
      const newer = yield* poll(tick.summary(summaryOf(9))).pipe(Effect.forkChild);
      yield* TestClock.setTime(2 * TICK_MS + COLLECT_MS + 3_000);
      assert.isTrue(Exit.isFailure(yield* Fiber.join(older)));
      const before = sent.length;
      // The newer poll still refreshes this tick, so a read outside a poll reuses last tick's.
      const read = yield* tick.summary(summaryOf(7)).pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      assert.strictEqual(sent.length, before);
      yield* TestClock.adjust("10 seconds");
      yield* Fiber.join(read);
      yield* Fiber.join(newer);
    }).pipe(Effect.provide(layer));
  });

  it.effect("keeps a pull request GitHub cannot find for the tick, and answers the rest", () => {
    const { layer, sent } = harness({
      respond: (lookup) => (lookup.number === 404 ? { notFound: true } : answerFor(lookup)),
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS + 100_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const reads = yield* Effect.all(
        [Effect.exit(tick.summary(summaryOf(404))), Effect.exit(tick.summary(summaryOf(7)))],
        { concurrency: "unbounded" },
      ).pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      const [missing, seven] = yield* Fiber.join(reads);
      assert.isTrue(Exit.isFailure(missing));
      assert.isTrue(Exit.isSuccess(seven));
      const again = yield* Effect.exit(tick.summary(summaryOf(404)));
      assert.isTrue(Exit.isFailure(again));
      assert.strictEqual(sent.length, 1);
    }).pipe(Effect.provide(layer));
  });

  it.effect("says a PR missing from a visible repository is not a credential problem", () => {
    const { layer } = harness({
      respond: (lookup) =>
        lookup.number === 404
          ? { pullRequest: null }
          : lookup.number === 403
            ? null
            : answerFor(lookup),
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS + 100_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const reads = yield* Effect.all(
        [Effect.flip(tick.summary(summaryOf(404))), tick.summary(summaryOf(403))],
        { concurrency: "unbounded" },
      ).pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      const [missing, hidden] = yield* Fiber.join(reads);
      assert.strictEqual(missing._tag, "GitHubApiNotFoundError");
      assert.isTrue(
        missing._tag === "GitHubApiNotFoundError" && missing.repositoryVisible === true,
      );
      assert.isUndefined(missing._tag === "GitHubApiNotFoundError" ? missing.accessHint : "hint");
      // NO twin: a repository GitHub did not show stays null, so the API keeps the credential hint.
      assert.isNull(hidden);
    }).pipe(Effect.provide(layer));
  });

  it.effect("says NO to keeping a document that failed in transport", () => {
    const { layer, sent } = harness({ respond: answerFor, status: 502 });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS + 100_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const read = () =>
        Effect.gen(function* () {
          const fiber = yield* Effect.exit(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
          yield* TestClock.adjust("1 minute");
          return yield* Fiber.join(fiber);
        });
      assert.isTrue(Exit.isFailure(yield* read()));
      const before = sent.length;
      assert.isTrue(Exit.isFailure(yield* read()));
      assert.isAbove(sent.length, before);
    }).pipe(Effect.provide(layer));
  });

  it.effect("forgets a head once a pull request was opened on it", () => {
    const { layer, sent } = harness({ respond: answerFor });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS + 100_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const read = () =>
        Effect.gen(function* () {
          const fiber = yield* tick.head(headOf("feat/a")).pipe(Effect.forkChild);
          yield* TestClock.adjust("50 millis");
          return yield* Fiber.join(fiber);
        });
      yield* read();
      yield* read();
      assert.strictEqual(sent.length, 1);
      yield* tick.forgetHead({ host: "GitHub.com", head: "feat/a" });
      yield* read();
      assert.strictEqual(sent.length, 2);
    }).pipe(Effect.provide(layer));
  });

  /** Reads feat/a twice, the first answer one second in flight; returns the documents sent. */
  const readHeadTwice = (forgetInFlight: boolean) => {
    const { layer, sent } = harness({ respond: answerFor, responseDelayMs: 1_000 });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS + 100_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const first = yield* tick.head(headOf("feat/a")).pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      assert.strictEqual(sent.length, 1);
      if (forgetInFlight) yield* tick.forgetHead({ host: "github.com", head: "feat/a" });
      yield* TestClock.adjust("1 second");
      yield* Fiber.join(first);
      const second = yield* tick.head(headOf("feat/a")).pipe(Effect.forkChild);
      yield* TestClock.adjust("2 seconds");
      yield* Fiber.join(second);
      return sent.length;
    }).pipe(Effect.provide(layer));
  };

  it.effect("forgets a head whose document was already in flight", () =>
    Effect.map(readHeadTwice(true), (documents) => assert.strictEqual(documents, 2)),
  );

  it.effect("says NO to a second document for an in-flight head nobody forgot", () =>
    Effect.map(readHeadTwice(false), (documents) => assert.strictEqual(documents, 1)),
  );

  it.effect("fails its callers when the transport dies, and the next read sends again", () => {
    const { layer, sent } = harness({
      respond: () => {
        throw new Error("transport died");
      },
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(TICK_MS + 100_000);
      const tick = yield* GitHubPullRequestTick.GitHubPullRequestTick;
      const read = () =>
        Effect.gen(function* () {
          const fiber = yield* Effect.exit(tick.summary(summaryOf(7))).pipe(Effect.forkChild);
          yield* TestClock.adjust("1 minute");
          return yield* Fiber.join(fiber);
        });
      assert.isTrue(Exit.isFailure(yield* read()));
      assert.isTrue(Exit.isFailure(yield* read()));
      assert.strictEqual(sent.length, 2);
    }).pipe(Effect.provide(layer));
  });
});

describe("GitHubPullRequestTick packing", () => {
  const variables = (first: number) =>
    ({ first }) as unknown as Parameters<typeof GitHubPullRequestTick.weightOf>[0]["variables"];

  it("weighs a summary 1 and a head by what it last returned", () => {
    assert.strictEqual(
      GitHubPullRequestTick.weightOf({
        kind: "summary",
        variables: variables(1),
        fetched: undefined,
      }),
      1,
    );
    assert.strictEqual(
      GitHubPullRequestTick.weightOf({ kind: "head", variables: variables(1), fetched: undefined }),
      1,
    );
    assert.strictEqual(
      GitHubPullRequestTick.weightOf({
        kind: "head",
        variables: variables(20),
        fetched: undefined,
      }),
      4,
    );
    const fetchedWith = (count: number) => ({
      tick: 1,
      at: 0,
      exit: Exit.succeed({
        repository: { pullRequests: { nodes: Array.from({ length: count }, () => ({})) } },
      }) as never,
    });
    assert.strictEqual(
      GitHubPullRequestTick.weightOf({
        kind: "head",
        variables: variables(100),
        fetched: fetchedWith(12),
      }),
      3,
    );
    assert.strictEqual(
      GitHubPullRequestTick.weightOf({
        kind: "head",
        variables: variables(100),
        fetched: fetchedWith(500),
      }),
      20,
    );
  });

  it("splits callers' slices by weight and lets riders only fill room", () => {
    const weight = (entry: number) => entry;
    assert.deepStrictEqual(GitHubPullRequestTick.pack([60, 30, 20], [5, 50], weight, 100), [
      [60, 30, 5],
      [20, 50],
    ]);
  });

  it("says NO to a document for riders alone", () => {
    assert.deepStrictEqual(
      GitHubPullRequestTick.pack([], [1, 2], (entry: number) => entry, 100),
      [],
    );
  });
});
