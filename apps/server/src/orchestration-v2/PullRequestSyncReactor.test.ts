import { SourceControlProviderKind } from "@t3tools/contracts";
import * as Stream from "effect/Stream";
import {
  EventId,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  PullRequestOperationError,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2Command as OrchestrationCommand,
  type OrchestrationV2InternalCommand,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationProjectShell,
  type PullRequestRef,
  type PullRequestStack,
  type PullRequestSummary,
  type ThreadPullRequestKey,
  type ThreadPullRequestLink,
  type ThreadPullRequestSnapshot,
} from "@t3tools/contracts";
import * as SourceControlRateLimit from "@t3tools/source-control-core/server/SourceControlRateLimit";
import { assert, describe, it } from "@effect/vitest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import { TestClock } from "effect/testing";

import { BACKGROUND_PULL_REQUEST_POLL_INTERVAL } from "../git/backgroundPullRequestPoll.ts";
import * as GitManager from "../git/GitManager.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import * as ServerActivation from "../serverActivation.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as PullRequestSyncReactor from "./PullRequestSyncReactor.ts";
import { type PullRequestTestThread } from "../../testkit/PullRequestFixtures.ts";

const NOW = "2026-08-28T12:00:00.000Z";
// The first background tick boundary after NOW; tests that count polls start on it, where the poll
// and the retry sweep run a whole and a half tick after start.
const TICK_MS = Duration.toMillis(BACKGROUND_PULL_REQUEST_POLL_INTERVAL);
const TICK_START_MS = Math.ceil(Date.parse(NOW) / TICK_MS) * TICK_MS;
const PROJECT_ID = ProjectId.make("sync-project");

type SyncCommand = Extract<
  OrchestrationCommand,
  { readonly type: "thread.pull-request-link.sync" }
>;
type LinkCommand = Extract<OrchestrationCommand, { readonly type: "thread.pull-request.link" }>;
type ChecksReopenCommand = Extract<
  OrchestrationV2InternalCommand,
  { readonly type: "thread.pull-request-watch.checks-reopen" }
>;

const testCrypto = SecureRandom.make((size) => new Uint8Array(size).fill(1));

function makeProject(id: ProjectId = PROJECT_ID): OrchestrationProjectShell {
  return {
    id,
    title: `Project ${id}`,
    workspaceRoot: "/workspace/project",
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-08-01T00:00:00.000Z",
    updatedAt: NOW,
  };
}

function makeThread(
  id: string,
  overrides: Partial<PullRequestTestThread> = {},
): PullRequestTestThread {
  return {
    id: ThreadId.make(id),
    projectId: PROJECT_ID,
    title: id,
    modelSelection: {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-5",
    },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    pullRequests: [],
    createdAt: "2026-08-01T00:00:00.000Z",
    updatedAt: "2026-08-20T00:00:00.000Z",
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    latestUserMessageAt: "2026-08-20T00:00:00.000Z",
    ...overrides,
  };
}

function makeLink(
  number: number,
  snapshot: Partial<ThreadPullRequestSnapshot> | null = null,
  overrides: Partial<ThreadPullRequestLink> = {},
): ThreadPullRequestLink {
  return {
    host: "github.com",
    repository: "owner/repository",
    number,
    url: `https://github.com/owner/repository/pull/${number}`,
    source: "manual",
    linkedAt: "2026-08-10T00:00:00.000Z",
    snapshot:
      snapshot === null
        ? null
        : {
            state: "open",
            title: "Pull request",
            headBranch: "feature",
            baseBranch: "main",
            isDraft: false,
            updatedAt: "2026-08-27T00:00:00.000Z",
            syncedAt: "2026-08-27T00:00:00.000Z",
            ...snapshot,
          },
    stack: null,
    ...overrides,
  };
}

interface TestShellSnapshot {
  readonly snapshotSequence: number;
  readonly projects: ReadonlyArray<OrchestrationProjectShell>;
  readonly threads: ReadonlyArray<PullRequestTestThread>;
  readonly updatedAt: string;
}

function makeSnapshot(
  threads: ReadonlyArray<PullRequestTestThread>,
  snapshotSequence = 1,
): TestShellSnapshot {
  return {
    snapshotSequence,
    projects: [makeProject()],
    threads,
    updatedAt: NOW,
  };
}

function makeSummary(
  input: PullRequestRef,
  overrides: Partial<PullRequestSummary> = {},
): PullRequestSummary {
  return {
    provider: SourceControlProviderKind.make("github"),
    projectId: input.projectId,
    repository: input.repository,
    number: input.number,
    title: "Pull request",
    url: `https://github.com/${input.repository}/pull/${input.number}`,
    state: "open",
    headBranch: "feature",
    baseBranch: "main",
    updatedAt: "2026-08-27T00:00:00.000Z",
    ...overrides,
  };
}

interface HarnessOptions {
  readonly invalidate?: PullRequestService.PullRequestService["Service"]["invalidate"];
  readonly batchesReads?: (input: PullRequestRef) => boolean;
  readonly snapshot: TestShellSnapshot;
  readonly summary?: (
    input: PullRequestRef,
  ) => Effect.Effect<PullRequestSummary, PullRequestService.PullRequestError>;
  readonly stack?: (
    input: PullRequestRef,
  ) => Effect.Effect<PullRequestStack | null, PullRequestOperationError>;
  readonly onSync?: (command: SyncCommand) => Effect.Effect<unknown>;
  // Runs after a thread read has taken its snapshot, before the reactor sees it.
  readonly afterSnapshot?: (threadId: ThreadId | undefined) => Effect.Effect<void>;
}

const makeHarness = Effect.fn("makePullRequestSyncHarness")(function* (options: HarnessOptions) {
  const activation = yield* Deferred.make<void>();
  const snapshots = yield* Ref.make(options.snapshot);
  const snapshotReads = yield* Queue.unbounded<void>();
  const shellSnapshotReads = yield* Ref.make(0);
  const syncCommands = yield* Ref.make<ReadonlyArray<SyncCommand>>([]);
  const linkCommands = yield* Ref.make<ReadonlyArray<LinkCommand>>([]);
  const reopenCommands = yield* Queue.unbounded<ChecksReopenCommand>();
  const summaryCalls = yield* Ref.make<ReadonlyArray<PullRequestRef>>([]);
  const stackCalls = yield* Ref.make<ReadonlyArray<PullRequestRef>>([]);
  const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
  const stateChanges = yield* Queue.unbounded<ThreadPullRequestKey>();

  const summary: PullRequestService.PullRequestService["Service"]["summary"] = (
    input,
    readOptions,
  ) =>
    Effect.gen(function* () {
      assert.strictEqual(readOptions?.recoverTransientFailure, false);
      yield* Ref.update(summaryCalls, (calls) => [...calls, input]);
      return yield* options.summary?.(input) ?? Effect.succeed(makeSummary(input));
    });

  const stack: PullRequestService.PullRequestService["Service"]["stack"] = (input, readOptions) =>
    Effect.gen(function* () {
      assert.strictEqual(readOptions?.includeDetails, false);
      yield* Ref.update(stackCalls, (calls) => [...calls, input]);
      return yield* options.stack?.(input) ?? Effect.succeed(null);
    });

  const dispatch: Orchestrator.OrchestratorV2Shape["dispatch"] = (command) => {
    if (command.type === "thread.pull-request-link.sync") {
      return Ref.update(syncCommands, (recorded) => [...recorded, command]).pipe(
        Effect.andThen(options.onSync?.(command) ?? Effect.void),
        Effect.as({ sequence: 1, storedEvents: [] }),
      );
    }
    if (command.type === "thread.pull-request.link") {
      return Ref.update(linkCommands, (recorded) => [...recorded, command]).pipe(
        Effect.as({ sequence: 1, storedEvents: [] }),
      );
    }
    if (command.type === "thread.pull-request-watch.checks-reopen") {
      return Queue.offer(reopenCommands, command).pipe(
        Effect.as({ sequence: 1, storedEvents: [] }),
      );
    }
    return Effect.die(new Error(`Unexpected command: ${command.type}`));
  };

  const layerDependencies = Layer.mergeAll(
    Layer.mock(PullRequestService.PullRequestService)({
      pollsChecks: () => false,
      withSharedProjectReads: (effect) => effect,
      batchesReads: (input) => Effect.succeed(options.batchesReads?.(input) ?? true),
      summary,
      stack,
      invalidate: options.invalidate ?? (() => Effect.void),
      subscribeStateChanges: Effect.succeed(Stream.fromQueue(stateChanges)),
    }),
    Layer.mock(GitManager.GitManager)({
      subscribePullRequestStateChanges: Effect.succeed(Stream.empty),
    }),
    Layer.mock(ProjectionStore.ProjectionStoreV2)({
      getThreadsWithPullRequests: (threadId) =>
        Queue.offer(snapshotReads, undefined).pipe(
          Effect.andThen(Ref.get(snapshots)),
          Effect.tap(() => options.afterSnapshot?.(threadId) ?? Effect.void),
          Effect.map((snapshot) =>
            snapshot.threads
              .filter(
                (thread) =>
                  (threadId === undefined || thread.id === threadId) &&
                  thread.archivedAt === null &&
                  thread.pullRequests.length > 0,
              )
              .map((thread) => ({
                id: thread.id,
                projectId: thread.projectId,
                lineage: thread.lineage ?? {
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: thread.id,
                },
                settledOverride: thread.settledOverride,
                settledAt: thread.settledAt === null ? null : DateTime.makeUnsafe(thread.settledAt),
                pullRequests: thread.pullRequests,
              })),
          ),
        ),
    }),
    Layer.mock(Orchestrator.OrchestratorV2)({
      getShellSnapshot: () =>
        Ref.update(shellSnapshotReads, (count) => count + 1).pipe(
          Effect.andThen(Effect.die(new Error("pull request sync must not read the shell"))),
        ),
      dispatch,
      streamReactorEvents: () => Stream.fromQueue(domainEvents),
    }),
    Layer.succeed(ServerActivation.ServerActivation, Deferred.await(activation)),
    Layer.succeed(SecureRandom.SecureRandom, testCrypto),
  );

  return {
    activation,
    snapshots,
    snapshotReads,
    shellSnapshotReads,
    syncCommands,
    linkCommands,
    reopenCommands,
    summaryCalls,
    stackCalls,
    domainEvents,
    stateChanges,
    layer: PullRequestSyncReactor.layer.pipe(Layer.provide(layerDependencies)),
  };
});

type Harness = Effect.Success<ReturnType<typeof makeHarness>>;

const startAndSweep = Effect.fn("startPullRequestSyncHarness")(function* (fixture: Harness) {
  const reactor = yield* PullRequestSyncReactor.PullRequestSyncReactor;
  yield* reactor.start();
  yield* Deferred.succeed(fixture.activation, undefined);
  yield* Queue.take(fixture.snapshotReads);
  yield* reactor.drain;
  return reactor;
});

/** A person's refresh or run action; other requests wait for the next poll or retry sweep. */
const PERSON_REQUEST = { immediate: true } as const;

const pollAgain = Effect.fn("pollPullRequestSyncHarness")(function* (
  fixture: Harness,
  reactor: PullRequestSyncReactor.PullRequestSyncReactor["Service"],
) {
  yield* TestClock.adjust(BACKGROUND_PULL_REQUEST_POLL_INTERVAL);
  yield* Queue.take(fixture.snapshotReads);
  yield* reactor.drain;
  yield* Queue.clear(fixture.snapshotReads);
});

// Sweeps run every half tick, from a tick boundary: the retry sweep between polls, then the poll.
const HALF_TICK = Duration.millis(Duration.toMillis(BACKGROUND_PULL_REQUEST_POLL_INTERVAL) / 2);

const sweepAgain = Effect.fn("sweepPullRequestSyncHarness")(function* (
  fixture: Harness,
  reactor: PullRequestSyncReactor.PullRequestSyncReactor["Service"],
) {
  yield* TestClock.adjust(HALF_TICK);
  yield* Queue.take(fixture.snapshotReads);
  yield* reactor.drain;
});

const sweepFor = Effect.fn("sweepPullRequestSyncHarnessFor")(function* (
  fixture: Harness,
  reactor: PullRequestSyncReactor.PullRequestSyncReactor["Service"],
  sweeps: number,
) {
  for (let sweep = 0; sweep < sweeps; sweep++) yield* sweepAgain(fixture, reactor);
});

const failingGitLabLink = makeLink(13, null, {
  host: "gitlab.com",
  url: "https://gitlab.com/owner/repository/-/merge_requests/13",
});

const gitLabCliFailure = new PullRequestOperationError({
  operation: "summary",
  detail: "GitLab CLI command failed",
});

function runUpdated(
  threadId: ThreadId,
  status: OrchestrationV2Run["status"],
): OrchestrationV2DomainEvent {
  const runId = RunId.make(`run:${threadId}:1`);
  const at = DateTime.makeUnsafe(NOW);
  return {
    type: "run.updated",
    id: EventId.make(`event:${threadId}:${status}`),
    threadId,
    runId,
    occurredAt: at,
    payload: {
      id: runId,
      threadId,
      ordinal: 1,
      providerInstanceId: ProviderInstanceId.make("codex"),
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
      providerThreadId: null,
      userMessageId: MessageId.make(`message:${threadId}:1`),
      rootNodeId: null,
      activeAttemptId: null,
      status,
      requestedAt: at,
      startedAt: at,
      completedAt: at,
      checkpointId: null,
      contextHandoffId: null,
    },
  };
}

function commandRan(
  threadId: ThreadId,
  input: string,
  output?: string,
  name = "command",
): OrchestrationV2DomainEvent {
  const runId = RunId.make(`run:${threadId}:1`);
  const at = DateTime.makeUnsafe(NOW);
  return {
    type: "turn-item.updated",
    id: EventId.make(`event:${threadId}:${name}`),
    threadId,
    runId,
    occurredAt: at,
    payload: {
      id: TurnItemId.make(`item:${threadId}:${name}`),
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "completed",
      title: null,
      startedAt: at,
      completedAt: at,
      updatedAt: at,
      type: "command_execution",
      input,
      ...(output === undefined ? {} : { output }),
    },
  };
}

function applySync(
  snapshot: TestShellSnapshot,
  commands: ReadonlyArray<SyncCommand>,
): TestShellSnapshot {
  return {
    ...snapshot,
    snapshotSequence: snapshot.snapshotSequence + 1,
    threads: snapshot.threads.map((thread) => ({
      ...thread,
      pullRequests: thread.pullRequests.map((link) => {
        const command = commands.findLast(
          (candidate) => candidate.threadId === thread.id && candidate.number === link.number,
        );
        return command === undefined
          ? link
          : { ...link, snapshot: command.snapshot, stack: command.stack };
      }),
    })),
  };
}

/** A thread with an open pull request whose merge command marks the end of earlier events. */
const MERGING_THREAD = ThreadId.make("merging");

/** The link commands `events` dispatch, read once the reactor has handled them all. */
const linksFrom = Effect.fn("linksFrom")(function* (
  fixture: Harness,
  reactor: PullRequestSyncReactor.PullRequestSyncReactor["Service"],
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
) {
  yield* Ref.set(fixture.linkCommands, []);
  yield* Queue.offerAll(fixture.domainEvents, [
    ...events,
    commandRan(MERGING_THREAD, "gh pr merge 7", undefined, "merge"),
  ]);
  yield* Queue.take(fixture.snapshotReads);
  yield* Queue.take(fixture.snapshotReads);
  yield* reactor.drain;
  return yield* Ref.get(fixture.linkCommands);
});

const FIRST_READ_THREAD = ThreadId.make("first-read");
const SETTLED_THREAD = ThreadId.make("settled");

/** Open pull requests 7 (the merging thread's) and 8, plus the new links under test. */
const firstReadSnapshot = (
  links: ReadonlyArray<ThreadPullRequestLink>,
  settledLinks: ReadonlyArray<ThreadPullRequestLink> = [],
) =>
  makeSnapshot([
    makeThread(MERGING_THREAD, { pullRequests: [makeLink(7, { state: "open" })] }),
    makeThread("busy", { pullRequests: [makeLink(8, { state: "open" })] }),
    makeThread(FIRST_READ_THREAD, { pullRequests: [...links] }),
    makeThread(SETTLED_THREAD, {
      settledOverride: "settled",
      settledAt: "2026-08-21T00:00:00.000Z",
      pullRequests: [...settledLinks],
    }),
  ]);

function linkUpdated(threadId: ThreadId, link: ThreadPullRequestLink): OrchestrationV2DomainEvent {
  return {
    type: "thread.pull-request-link-updated",
    id: EventId.make(`event:${threadId}:link:${link.number}`),
    threadId,
    occurredAt: DateTime.makeUnsafe(NOW),
    payload: link,
  };
}

const mergingSnapshot = () =>
  makeSnapshot([makeThread(MERGING_THREAD, { pullRequests: [makeLink(7, { state: "open" })] })]);

describe("PullRequestSyncReactor", () => {
  it.effect("snapshots an unsynced link once and writes it to the thread", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([makeThread("one", { pullRequests: [makeLink(42)] })]),
        summary: (input) => Effect.succeed(makeSummary(input, { title: "Ship it", isDraft: true })),
      });

      yield* Effect.gen(function* () {
        yield* startAndSweep(fixture);

        assert.deepStrictEqual(yield* Ref.get(fixture.summaryCalls), [
          {
            projectId: PROJECT_ID,
            host: "github.com",
            repository: "owner/repository",
            number: 42,
          },
        ]);
        assert.deepStrictEqual(
          (yield* Ref.get(fixture.syncCommands)).map(({ commandId: _, ...rest }) => rest),
          [
            {
              type: "thread.pull-request-link.sync",
              threadId: ThreadId.make("one"),
              host: "github.com",
              repository: "owner/repository",
              number: 42,
              snapshot: {
                state: "open",
                title: "Ship it",
                headBranch: "feature",
                baseBranch: "main",
                isDraft: true,
                updatedAt: "2026-08-27T00:00:00.000Z",
                syncedAt: NOW,
                closedAt: null,
                mergedAt: null,
              },
              stack: null,
            },
          ],
        );
        assert.strictEqual((yield* Ref.get(fixture.stackCalls)).length, 1);
        assert.strictEqual(yield* Ref.get(fixture.shellSnapshotReads), 0);
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("asks the host once for a pull request shared by two threads in one project", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("one", { pullRequests: [makeLink(42)] }),
          makeThread("two", {
            pullRequests: [makeLink(42, null, { repository: "Owner/Repository" })],
          }),
        ]),
      });

      yield* Effect.gen(function* () {
        yield* startAndSweep(fixture);

        assert.strictEqual((yield* Ref.get(fixture.summaryCalls)).length, 1);
        assert.strictEqual((yield* Ref.get(fixture.stackCalls)).length, 1);
        const commands = yield* Ref.get(fixture.syncCommands);
        assert.deepStrictEqual(
          commands
            .map((command) => [command.threadId, command.repository] as const)
            .sort((left, right) => left[0].localeCompare(right[0])),
          [
            [ThreadId.make("one"), "owner/repository"],
            [ThreadId.make("two"), "Owner/Repository"],
          ],
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("dispatches nothing when the host snapshot is unchanged", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([makeThread("one", { pullRequests: [makeLink(42)] })]),
        summary: (input) => Effect.succeed(makeSummary(input, { updatedAt: NOW })),
      });

      yield* Effect.gen(function* () {
        const reactor = yield* startAndSweep(fixture);
        const firstSweep = yield* Ref.get(fixture.syncCommands);
        assert.strictEqual(firstSweep.length, 1);
        yield* Ref.update(fixture.snapshots, (snapshot) => applySync(snapshot, firstSweep));

        yield* pollAgain(fixture, reactor);

        assert.strictEqual((yield* Ref.get(fixture.summaryCalls)).length, 2);
        assert.strictEqual((yield* Ref.get(fixture.stackCalls)).length, 1);
        assert.strictEqual((yield* Ref.get(fixture.syncCommands)).length, 1);
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("keeps the known mergeability while the host recomputes it", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const answers = yield* Ref.make<ReadonlyArray<"unknown" | "mergeable">>([
        "unknown",
        "mergeable",
      ]);
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("one", {
            pullRequests: [makeLink(42, { mergeability: "conflicting" })],
          }),
        ]),
        summary: (input) =>
          Ref.modify(answers, ([next = "mergeable", ...rest]) => [
            makeSummary(input, { mergeability: next }),
            rest,
          ]),
      });

      yield* Effect.gen(function* () {
        const reactor = yield* startAndSweep(fixture);
        assert.deepStrictEqual(yield* Ref.get(fixture.syncCommands), []);

        // The fork reads every linked PR on the next poll tick.
        yield* pollAgain(fixture, reactor);
        assert.strictEqual((yield* Ref.get(fixture.summaryCalls)).length, 2);

        const commands = yield* Ref.get(fixture.syncCommands);
        assert.deepStrictEqual(
          commands.map((command) => command.snapshot.mergeability),
          ["mergeable"],
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("stops asking the host once a pull request is merged", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("merged", {
            pullRequests: [makeLink(1, { state: "merged", mergedAt: "2026-08-27T00:00:00.000Z" })],
          }),
        ]),
      });

      yield* Effect.gen(function* () {
        const reactor = yield* startAndSweep(fixture);
        yield* pollAgain(fixture, reactor);

        assert.deepStrictEqual(yield* Ref.get(fixture.summaryCalls), []);
        assert.deepStrictEqual(yield* Ref.get(fixture.syncCommands), []);

        yield* reactor.requestSync(
          {
            host: "github.com",
            repository: "owner/repository",
            number: 1,
          },
          PERSON_REQUEST,
        );
        yield* Queue.take(fixture.snapshotReads);
        yield* reactor.drain;

        assert.deepStrictEqual(
          (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
          [1],
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("syncs a pull request a reader saw merge without waiting for the sweep", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const state = yield* Ref.make<PullRequestSummary["state"]>("open");
      const invalidated = yield* Ref.make<ReadonlyArray<number>>([]);
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("agent", { pullRequests: [makeLink(7, { state: "open" })] }),
        ]),
        summary: (input) =>
          Ref.get(state).pipe(
            Effect.map((current) =>
              makeSummary(input, current === "merged" ? { state: current, mergedAt: NOW } : {}),
            ),
          ),
        invalidate: ({ reference }) =>
          Ref.update(invalidated, (numbers) => [...numbers, reference?.number ?? -1]),
      });

      yield* Effect.gen(function* () {
        const reactor = yield* startAndSweep(fixture);
        yield* Ref.set(state, "merged");

        yield* Queue.offer(fixture.stateChanges, {
          host: "github.com",
          repository: "owner/repository",
          number: 7,
        });
        yield* Queue.take(fixture.snapshotReads);
        yield* reactor.drain;

        assert.deepStrictEqual(yield* Ref.get(invalidated), [7]);
        assert.deepStrictEqual(
          (yield* Ref.get(fixture.syncCommands)).map((command) => command.snapshot.state),
          ["merged"],
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("preserves a refresh requested while an older host read is in flight", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const reading = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      let calls = 0;
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([]),
        summary: (input) =>
          Effect.gen(function* () {
            calls += 1;
            if (calls === 1) {
              yield* Deferred.succeed(reading, undefined);
              yield* Deferred.await(release);
            }
            return makeSummary(input, { state: calls === 1 ? "closed" : "open" });
          }),
      });
      yield* Effect.gen(function* () {
        const reactor = yield* startAndSweep(fixture);
        yield* Ref.set(
          fixture.snapshots,
          makeSnapshot([
            makeThread("closed", { pullRequests: [makeLink(2, { state: "closed" })] }),
          ]),
        );
        const key = { host: "github.com", repository: "owner/repository", number: 2 };
        yield* reactor.requestSync(key, PERSON_REQUEST);
        yield* Deferred.await(reading);
        yield* reactor.requestSync(key, PERSON_REQUEST);
        yield* Deferred.succeed(release, undefined);
        yield* reactor.drain;
        assert.strictEqual((yield* Ref.get(fixture.summaryCalls)).length, 2);
        assert.strictEqual((yield* Ref.get(fixture.syncCommands)).at(-1)?.snapshot.state, "open");
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("reads a settled thread's links once when it settles, then until unsettled", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("settled", {
            settledOverride: "settled",
            settledAt: "2026-08-21T00:00:00.000Z",
            pullRequests: [
              makeLink(5, { state: "open" }),
              makeLink(6, { state: "closed" }),
              makeLink(7),
            ],
          }),
        ]),
      });

      yield* Effect.gen(function* () {
        const reactor = yield* startAndSweep(fixture);
        assert.deepStrictEqual(yield* Ref.get(fixture.summaryCalls), []);

        const threadId = ThreadId.make("settled");
        const at = DateTime.makeUnsafe(NOW);
        yield* Queue.offer(fixture.domainEvents, {
          type: "thread.settled",
          id: EventId.make("event:settled"),
          threadId,
          occurredAt: at,
          payload: {
            createdBy: "user",
            creationSource: "web",
            id: threadId,
            projectId: PROJECT_ID,
            title: "settled",
            providerInstanceId: ProviderInstanceId.make("codex"),
            modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
            forkedFrom: null,
            createdAt: at,
            updatedAt: at,
            archivedAt: null,
            settledOverride: "settled",
            settledAt: at,
            lastVisitedAt: null,
            deletedAt: null,
          },
        });
        yield* Queue.take(fixture.snapshotReads);
        yield* Queue.take(fixture.snapshotReads);
        yield* reactor.drain;
        assert.deepStrictEqual(
          (yield* Ref.getAndSet(fixture.summaryCalls, [])).map((call) => call.number).toSorted(),
          [5, 6],
        );
        for (let index = 0; index < 15; index += 1) yield* pollAgain(fixture, reactor);
        assert.deepStrictEqual(yield* Ref.get(fixture.summaryCalls), []);

        yield* Ref.update(fixture.snapshots, (snapshot) => ({
          ...snapshot,
          threads: snapshot.threads.map((thread) => ({
            ...thread,
            settledOverride: null,
            settledAt: null,
          })),
        }));
        yield* sweepAgain(fixture, reactor);
        assert.deepStrictEqual(
          (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number).toSorted(),
          [5, 6, 7],
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("does not sweep a link an idle side chat inherited from its settled parent", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const parentId = ThreadId.make("parent");
      const inherited = makeLink(9, null, { linkedAt: "2026-08-10T00:00:00.000Z" });
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("parent", {
            settledOverride: "settled",
            settledAt: "2026-08-21T00:00:00.000Z",
            pullRequests: [inherited],
          }),
          makeThread("side-chat", {
            createdAt: "2026-08-15T00:00:00.000Z",
            lineage: {
              parentThreadId: parentId,
              relationshipToParent: "fork",
              rootThreadId: parentId,
              sideChat: true,
            },
            pullRequests: [inherited],
          }),
        ]),
        summary: (input) =>
          Effect.fail(
            new PullRequestOperationError({
              operation: "summary",
              detail: `pull request ${input.number} not found`,
              reason: "not-found",
            }),
          ),
      });

      yield* Effect.gen(function* () {
        const reactor = yield* startAndSweep(fixture);
        yield* sweepFor(fixture, reactor, 60);
        assert.deepStrictEqual(yield* Ref.get(fixture.summaryCalls), []);
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("still sweeps links a side chat watches or added after its parent settled", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const parentId = ThreadId.make("parent");
      const watch = {
        startedAt: NOW,
        headSha: "aaaaaaaaaa",
        failedChecks: [],
        passed: false,
        passedChecks: [],
        remarksThrough: NOW,
        remarkIds: [],
        conflicting: false,
        wakes: 0,
      };
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("parent", {
            settledOverride: "settled",
            settledAt: "2026-08-21T00:00:00.000Z",
            pullRequests: [makeLink(9), makeLink(10)],
          }),
          makeThread("side-chat", {
            createdAt: "2026-08-15T00:00:00.000Z",
            lineage: {
              parentThreadId: parentId,
              relationshipToParent: "fork",
              rootThreadId: parentId,
              sideChat: true,
            },
            pullRequests: [
              makeLink(9, null, { watch }),
              makeLink(10),
              makeLink(11, null, { linkedAt: "2026-08-16T00:00:00.000Z" }),
            ],
          }),
        ]),
      });

      yield* Effect.gen(function* () {
        yield* startAndSweep(fixture);
        assert.deepStrictEqual(
          (yield* Ref.get(fixture.summaryCalls))
            .map((call) => call.number)
            .toSorted((a, b) => a - b),
          [9, 11],
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("auto-links missing native stack layers on active threads only", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const stack: PullRequestStack = {
        id: "stack-1",
        number: 42,
        url: "https://github.com/owner/repository/stack/1",
        base: "main",
        layers: [
          { number: 41, headBranch: "layer-1", state: "merged" },
          { number: 42, headBranch: "layer-2", state: "open" },
          { number: 43, headBranch: "layer-3", state: "open" },
        ],
      };
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("one", {
            pullRequests: [
              makeLink(42),
              makeLink(41, { state: "merged" }, { source: "stack-dismissed" }),
            ],
          }),
          makeThread("settled", {
            settledOverride: "settled",
            settledAt: "2026-08-21T00:00:00.000Z",
            pullRequests: [makeLink(42)],
          }),
        ]),
        stack: () => Effect.succeed(stack),
      });

      yield* Effect.gen(function* () {
        yield* startAndSweep(fixture);

        const syncCommands = yield* Ref.get(fixture.syncCommands);
        assert.deepStrictEqual(
          syncCommands.map((command) => [command.threadId, command.stack] as const),
          [
            [ThreadId.make("one"), { kind: "native", ...stack }],
            [ThreadId.make("settled"), { kind: "native", ...stack }],
          ],
        );
        assert.deepStrictEqual(
          (yield* Ref.get(fixture.linkCommands)).map(({ commandId: _, ...rest }) => rest),
          [
            {
              type: "thread.pull-request.link",
              threadId: ThreadId.make("one"),
              host: "github.com",
              repository: "owner/repository",
              number: 43,
              url: "https://github.com/owner/repository/pull/43",
              source: "stack",
            },
          ],
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("reads every linked pull request in one poll and none between polls", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(TICK_START_MS);
        const polled = yield* Ref.make<ReadonlyArray<boolean>>([]);
        const fixture = yield* makeHarness({
          snapshot: makeSnapshot([
            makeThread("busy", {
              pullRequests: [makeLink(1, { state: "open" }), makeLink(2, { state: "open" })],
            }),
            makeThread("closed", { pullRequests: [makeLink(3, { state: "closed" })] }),
          ]),
          summary: (input) =>
            Effect.gen(function* () {
              const scheduledPoll = yield* SourceControlRateLimit.ScheduledPoll;
              yield* Ref.update(polled, (reads) => [...reads, scheduledPoll]);
              return makeSummary(input);
            }),
        });

        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          yield* Ref.set(fixture.summaryCalls, []);
          yield* Ref.set(polled, []);

          // MUST-SAY-NO: the retry sweep between polls reads nothing already read this tick; open
          // links updated seconds ago wait too, since the ten-minute limit is what they are owed.
          yield* TestClock.adjust(HALF_TICK);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          assert.deepStrictEqual(yield* Ref.get(fixture.summaryCalls), []);

          yield* TestClock.adjust(HALF_TICK);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number).toSorted(),
            [1, 2, 3],
          );
          assert.deepStrictEqual(yield* Ref.get(polled), [true, true, true]);
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );

  it.effect("polls on the next tick boundary, not a whole tick after start", () =>
    Effect.scoped(
      Effect.gen(function* () {
        // Thirty seconds before a boundary, so every server polls in the same window.
        yield* TestClock.setTime(TICK_START_MS - 30_000);
        const fixture = yield* makeHarness({
          snapshot: makeSnapshot([
            makeThread("busy", { pullRequests: [makeLink(1, { state: "open" })] }),
          ]),
        });

        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          yield* Ref.set(fixture.summaryCalls, []);

          // MUST-SAY-NO: a second before the boundary nothing has swept.
          yield* TestClock.adjust("29 seconds");
          assert.strictEqual(yield* Queue.size(fixture.snapshotReads), 0);

          yield* TestClock.adjust("1 second");
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
            [1],
          );
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );

  it.effect("retries a read the poll lost instead of waiting for the next poll", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(TICK_START_MS);
        const failing = yield* Ref.make(false);
        const fixture = yield* makeHarness({
          snapshot: makeSnapshot([
            makeThread("flaky", { pullRequests: [makeLink(7, { state: "open" })] }),
          ]),
          summary: (input) =>
            Effect.flatMap(Ref.get(failing), (down) =>
              down
                ? Effect.fail(
                    new PullRequestOperationError({ operation: "summary", detail: "host down" }),
                  )
                : Effect.succeed(makeSummary(input)),
            ),
        });

        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          yield* Ref.set(failing, true);
          yield* TestClock.adjust(BACKGROUND_PULL_REQUEST_POLL_INTERVAL);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          yield* Queue.clear(fixture.snapshotReads);
          yield* Ref.set(failing, false);
          yield* Ref.set(fixture.summaryCalls, []);

          // MUST-SAY-NO: a minute later nothing has swept; the retry waits for half the tick, so
          // a failing group costs one document between polls instead of one a minute.
          yield* TestClock.adjust("1 minute");
          assert.strictEqual(yield* Queue.size(fixture.snapshotReads), 0);
          assert.deepStrictEqual(yield* Ref.get(fixture.summaryCalls), []);

          yield* TestClock.adjust(Duration.subtract(HALF_TICK, Duration.minutes(1)));
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
            [7],
          );
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );

  // Repeated state changes for the same pull requests made the summary bursts.
  it.effect("reads a state change at once only the first time in a tick for its pull request", () =>
    Effect.scoped(
      Effect.gen(function* () {
        // 30 seconds before a tick boundary.
        yield* TestClock.setTime(Date.parse(NOW));
        const fixture = yield* makeHarness({
          snapshot: makeSnapshot([
            makeThread("busy", { pullRequests: [makeLink(7, { state: "open" })] }),
          ]),
        });
        const key = { host: "github.com", repository: "owner/repository", number: 7 };

        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          yield* Ref.set(fixture.summaryCalls, []);

          yield* Queue.offer(fixture.stateChanges, key);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
            [7],
          );
          yield* Ref.set(fixture.summaryCalls, []);

          // MUST-SAY-NO: the same pull request changing again this tick does not read again; it
          // waits for the retry sweep, half a tick at most, the only sweep until then.
          yield* Queue.offer(fixture.stateChanges, key);
          yield* TestClock.adjust(HALF_TICK);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          assert.strictEqual(yield* Queue.size(fixture.snapshotReads), 0);
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
            [7],
          );
          yield* Ref.set(fixture.summaryCalls, []);

          // A new tick reads its first change at once again.
          yield* Queue.offer(fixture.stateChanges, key);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
            [7],
          );
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );

  it.effect("MUST-SAY-NO: a person's request reads at once however often it comes in a tick", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse(NOW));
        const fixture = yield* makeHarness({
          snapshot: makeSnapshot([
            makeThread("busy", { pullRequests: [makeLink(7, { state: "open" })] }),
          ]),
        });
        const key = { host: "github.com", repository: "owner/repository", number: 7 };

        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          yield* Ref.set(fixture.summaryCalls, []);

          yield* Queue.offer(fixture.stateChanges, key);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          for (let index = 0; index < 2; index += 1) {
            yield* reactor.requestSync(key, PERSON_REQUEST);
            yield* Queue.take(fixture.snapshotReads);
            yield* reactor.drain;
          }
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
            [7, 7, 7],
          );
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );

  // Each new link read at once cost a summary document of its own, most of a day's summary reads.
  it.effect(
    "reads a new link's first snapshot in the next poll's document, not one of its own",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(TICK_START_MS);
          const polled = yield* Ref.make<ReadonlyArray<readonly [number, boolean]>>([]);
          const invalidated = yield* Ref.make<ReadonlyArray<number>>([]);
          const fixture = yield* makeHarness({
            snapshot: firstReadSnapshot([]),
            summary: (input) =>
              Effect.gen(function* () {
                const scheduledPoll = yield* SourceControlRateLimit.ScheduledPoll;
                yield* Ref.update(polled, (reads) => [
                  ...reads,
                  [input.number, scheduledPoll] as const,
                ]);
                return makeSummary(input);
              }),
            invalidate: ({ reference }) =>
              Ref.update(invalidated, (numbers) => [...numbers, reference?.number ?? -1]),
          });

          yield* Effect.gen(function* () {
            const reactor = yield* startAndSweep(fixture);
            yield* Ref.set(polled, []);
            const links = [makeLink(42), makeLink(43)];
            yield* Ref.set(fixture.snapshots, firstReadSnapshot([links[0]!], [links[1]!]));

            // MUST-SAY-NO: neither the link update nor a request sweep run right after it reads the
            // new link; the merge command marks the end of the events and reads only its own.
            yield* linksFrom(fixture, reactor, [
              linkUpdated(FIRST_READ_THREAD, links[0]!),
              linkUpdated(SETTLED_THREAD, links[1]!),
            ]);
            assert.deepStrictEqual(yield* Ref.getAndSet(polled, []), [[7, false]]);

            // MUST-SAY-NO: the retry sweep half a tick later does not read it either.
            yield* sweepAgain(fixture, reactor);
            assert.deepStrictEqual(yield* Ref.get(polled), []);
            yield* Ref.set(invalidated, []);

            // The poll reads both, the settled thread's too, fresh from the host.
            yield* sweepAgain(fixture, reactor);
            const read = yield* Ref.get(polled);
            assert.deepStrictEqual(
              read.filter(([number]) => number >= 42).toSorted(([a], [b]) => a - b),
              [
                [42, true],
                [43, true],
              ],
            );
            assert.deepStrictEqual(
              (yield* Ref.get(invalidated)).filter((number) => number >= 42).toSorted(),
              [42, 43],
            );
          }).pipe(Effect.provide(fixture.layer));
        }),
      ),
  );

  it.effect.each(["a person's refresh", "a state change"] as const)(
    "MUST-SAY-NO: %s still reads a new link at once",
    (asker) =>
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(TICK_START_MS);
          const fixture = yield* makeHarness({ snapshot: firstReadSnapshot([]) });

          yield* Effect.gen(function* () {
            const reactor = yield* startAndSweep(fixture);
            const link = makeLink(42);
            yield* Ref.set(fixture.snapshots, firstReadSnapshot([link]));
            yield* linksFrom(fixture, reactor, [linkUpdated(FIRST_READ_THREAD, link)]);
            yield* Ref.set(fixture.summaryCalls, []);

            if (asker === "a state change") yield* Queue.offer(fixture.stateChanges, link);
            else yield* reactor.requestSync(link, PERSON_REQUEST);
            yield* Queue.take(fixture.snapshotReads);
            yield* reactor.drain;
            assert.deepStrictEqual(
              (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
              [42],
            );
          }).pipe(Effect.provide(fixture.layer));
        }),
      ),
  );

  it.effect("retries a failed first read on the failure backoff, not at the next poll", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(TICK_START_MS);
        const failing = yield* Ref.make(true);
        const fixture = yield* makeHarness({
          snapshot: firstReadSnapshot([]),
          summary: (input) =>
            Effect.flatMap(Ref.get(failing), (down) =>
              down && input.number === 42
                ? Effect.fail(
                    new PullRequestOperationError({ operation: "summary", detail: "host down" }),
                  )
                : Effect.succeed(makeSummary(input)),
            ),
        });

        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          const link = makeLink(42);
          yield* Ref.set(fixture.snapshots, firstReadSnapshot([link]));
          yield* linksFrom(fixture, reactor, [linkUpdated(FIRST_READ_THREAD, link)]);
          yield* sweepFor(fixture, reactor, 2);
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).filter((call) => call.number === 42).length,
            1,
          );
          yield* Ref.set(failing, false);
          yield* Ref.set(fixture.summaryCalls, []);

          yield* sweepAgain(fixture, reactor);
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
            [42],
          );
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );

  it.effect("reads a link added while the poll reads in the poll after, not between", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(TICK_START_MS);
        const gate = yield* Ref.make<Deferred.Deferred<void> | null>(null);
        const reading = yield* Deferred.make<void>();
        const fixture = yield* makeHarness({
          snapshot: firstReadSnapshot([]),
          summary: (input) =>
            Effect.gen(function* () {
              const wait = yield* Ref.get(gate);
              if (wait !== null && input.number === 8) {
                yield* Deferred.succeed(reading, undefined);
                yield* Deferred.await(wait);
              }
              return makeSummary(input);
            }),
        });

        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          const release = yield* Deferred.make<void>();
          yield* Ref.set(gate, release);
          // The retry sweep, then the poll, which holds on pull request 8 until released.
          yield* TestClock.adjust(BACKGROUND_PULL_REQUEST_POLL_INTERVAL);
          yield* Deferred.await(reading);
          yield* Queue.clear(fixture.snapshotReads);
          yield* Ref.set(gate, null);

          const link = makeLink(42);
          yield* Ref.set(fixture.snapshots, firstReadSnapshot([link]));
          yield* Queue.offerAll(fixture.domainEvents, [
            linkUpdated(FIRST_READ_THREAD, link),
            commandRan(MERGING_THREAD, "gh pr merge 7", undefined, "merge"),
          ]);
          // The merge command's own thread read marks the link update handled.
          yield* Queue.take(fixture.snapshotReads);
          yield* Deferred.succeed(release, undefined);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          yield* Ref.set(fixture.summaryCalls, []);

          // MUST-SAY-NO: the poll that was reading took no note of it, nor does the retry sweep.
          yield* sweepAgain(fixture, reactor);
          assert.deepStrictEqual(yield* Ref.get(fixture.summaryCalls), []);

          yield* sweepAgain(fixture, reactor);
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls))
              .map((call) => call.number)
              .filter((number) => number === 42),
            [42],
          );
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );

  it.effect("keeps a link added after the poll's snapshot for the next poll", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(TICK_START_MS);
        const gate = yield* Ref.make<Deferred.Deferred<void> | null>(null);
        const snapshotTaken = yield* Deferred.make<void>();
        const fixture = yield* makeHarness({
          snapshot: firstReadSnapshot([]),
          afterSnapshot: (threadId) =>
            Effect.gen(function* () {
              const wait = yield* Ref.get(gate);
              if (wait === null || threadId !== undefined) return;
              yield* Ref.set(gate, null);
              yield* Deferred.succeed(snapshotTaken, undefined);
              yield* Deferred.await(wait);
            }),
        });

        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          yield* sweepAgain(fixture, reactor);
          const release = yield* Deferred.make<void>();
          // The poll's snapshot holds no pull request 42; the link arrives before the poll reads.
          yield* Ref.set(gate, release);
          yield* TestClock.adjust(HALF_TICK);
          yield* Deferred.await(snapshotTaken);
          const link = makeLink(42);
          yield* Ref.set(fixture.snapshots, firstReadSnapshot([link]));
          yield* Queue.offerAll(fixture.domainEvents, [
            linkUpdated(FIRST_READ_THREAD, link),
            commandRan(MERGING_THREAD, "gh pr merge 7", undefined, "merge"),
          ]);
          // The poll's read, then the merge command's thread read, which marks the link handled.
          yield* Queue.take(fixture.snapshotReads);
          yield* Queue.take(fixture.snapshotReads);
          yield* Deferred.succeed(release, undefined);
          // The merge's requested sweep after the poll.
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          yield* Ref.set(fixture.summaryCalls, []);

          // MUST-SAY-NO: the retry sweep does not read pull request 42 in a document of its own.
          yield* sweepAgain(fixture, reactor);
          assert.deepStrictEqual(yield* Ref.get(fixture.summaryCalls), []);

          yield* sweepAgain(fixture, reactor);
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls))
              .map((call) => call.number)
              .filter((number) => number === 42),
            [42],
          );
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );

  it.effect("keeps existing snapshots and continues when the host fails", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("failing", { pullRequests: [makeLink(7, { state: "open" })] }),
          makeThread("fine", { pullRequests: [makeLink(8)] }),
        ]),
        summary: (input) =>
          input.number === 7
            ? Effect.fail(
                new PullRequestOperationError({ operation: "summary", detail: "host down" }),
              )
            : Effect.succeed(makeSummary(input)),
      });

      yield* Effect.gen(function* () {
        yield* startAndSweep(fixture);

        assert.deepStrictEqual(
          (yield* Ref.get(fixture.syncCommands)).map((command) => command.number),
          [8],
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect(
    "caps the failed-read backoff at the slow cadence and restarts it after a success",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(TICK_START_MS);
          const failing = yield* Ref.make(true);
          const fixture = yield* makeHarness({
            snapshot: makeSnapshot([makeThread("one", { pullRequests: [failingGitLabLink] })]),
            summary: (input) =>
              Ref.get(failing).pipe(
                Effect.flatMap((fails) =>
                  fails ? Effect.fail(gitLabCliFailure) : Effect.succeed(makeSummary(input)),
                ),
              ),
          });
          yield* Effect.gen(function* () {
            const reactor = yield* startAndSweep(fixture);
            // Sweeps come every half tick, so a backoff shorter than that waits for the next one.
            const readSweeps = [0];
            const sweepRange = Effect.fnUntraced(function* (from: number, to: number) {
              for (let sweep = from; sweep <= to; sweep++) {
                const before = (yield* Ref.get(fixture.summaryCalls)).length;
                yield* sweepAgain(fixture, reactor);
                if ((yield* Ref.get(fixture.summaryCalls)).length > before) readSweeps.push(sweep);
              }
            });

            // Backoffs of 1, 2 and 4 minutes each wait one sweep; 8 waits two; the fifteen-minute
            // cap waits four, at 19-minute steps.
            yield* sweepRange(1, 17);
            assert.deepStrictEqual(readSweeps, [0, 1, 2, 3, 5, 9, 13, 17]);

            yield* Ref.set(failing, false);
            yield* sweepRange(18, 24);
            yield* Ref.set(failing, true);
            readSweeps.length = 0;
            // A success restarts the backoff at its shortest step.
            yield* sweepRange(25, 30);
            assert.deepStrictEqual(readSweeps, [25, 26, 27, 28, 30]);
          }).pipe(Effect.provide(fixture.layer));
        }),
      ),
  );

  it.effect("reads a backed-off link at once when a refresh asks, then keeps backing off", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse(NOW));
        const fixture = yield* makeHarness({
          snapshot: makeSnapshot([makeThread("one", { pullRequests: [failingGitLabLink] })]),
          summary: () => Effect.fail(gitLabCliFailure),
        });
        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          yield* sweepFor(fixture, reactor, 2);
          const backedOffReads = (yield* Ref.get(fixture.summaryCalls)).length;

          yield* reactor.requestSync(failingGitLabLink, PERSON_REQUEST);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;
          assert.strictEqual((yield* Ref.get(fixture.summaryCalls)).length, backedOffReads + 1);

          // The refresh failed with the backoff doubled to 8 minutes: the retry sweep half a tick
          // later waits, and the poll a tick later reads.
          yield* sweepFor(fixture, reactor, 1);
          assert.strictEqual((yield* Ref.get(fixture.summaryCalls)).length, backedOffReads + 1);
          yield* sweepAgain(fixture, reactor);
          assert.strictEqual((yield* Ref.get(fixture.summaryCalls)).length, backedOffReads + 2);
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );

  it.effect.each(["gh pr merge 7 --squash 2>&1 | tail -3"])(
    "reads open links fresh only for a thread that ran `%s`",
    (mergeCommand) =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse(NOW));
        const state = yield* Ref.make<PullRequestSummary["state"]>("open");
        const invalidated = yield* Ref.make<ReadonlyArray<number>>([]);
        const fixture = yield* makeHarness({
          snapshot: makeSnapshot([
            makeThread("agent", { pullRequests: [makeLink(7, { state: "open" })] }),
            makeThread("other", { pullRequests: [makeLink(9, { state: "open" })] }),
          ]),
          summary: (input) =>
            Ref.get(state).pipe(
              Effect.map((current) =>
                makeSummary(input, current === "merged" ? { state: current, mergedAt: NOW } : {}),
              ),
            ),
          invalidate: ({ reference }) =>
            Ref.update(invalidated, (numbers) => [...numbers, reference?.number ?? -1]),
        });

        yield* Effect.gen(function* () {
          const reactor = yield* startAndSweep(fixture);
          yield* Ref.set(state, "merged");
          yield* Ref.set(fixture.summaryCalls, []);

          yield* Queue.offerAll(fixture.domainEvents, [
            commandRan(ThreadId.make("other"), "gh pr view 9"),
            runUpdated(ThreadId.make("other"), "completed"),
            commandRan(ThreadId.make("agent"), mergeCommand),
            runUpdated(ThreadId.make("agent"), "completed"),
          ]);
          yield* Queue.take(fixture.snapshotReads);
          yield* Queue.take(fixture.snapshotReads);
          yield* reactor.drain;

          assert.deepStrictEqual(yield* Ref.get(invalidated), [7]);
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.summaryCalls)).map((call) => call.number),
            [7],
          );
          assert.deepStrictEqual(
            (yield* Ref.get(fixture.syncCommands)).map((command) => [
              command.number,
              command.snapshot.state,
            ]),
            [[7, "merged"]],
          );
        }).pipe(Effect.provide(fixture.layer));
      }),
  );

  it.effect("reopens a watch's checks when its thread's agent pushes", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const watch = {
        startedAt: NOW,
        headSha: "aaaaaaaaaa",
        failedChecks: [],
        passed: true,
        passedChecks: ["test"],
        remarksThrough: NOW,
        remarkIds: [],
        conflicting: false,
        wakes: 0,
      };
      const watchedLink = makeLink(
        7,
        { state: "open" },
        { watch: { ...watch, checksPending: false } },
      );
      const fixture = yield* makeHarness({
        snapshot: makeSnapshot([
          makeThread("agent-heredoc", { pullRequests: [watchedLink] }),
          makeThread("agent-push", { pullRequests: [watchedLink] }),
          makeThread("agent-stack", { pullRequests: [watchedLink] }),
          makeThread("unread", {
            pullRequests: [makeLink(8, { state: "open" }, { watch })],
          }),
        ]),
      });

      yield* Effect.gen(function* () {
        yield* startAndSweep(fixture);
        const agentHeredoc = ThreadId.make("agent-heredoc");
        const agentPush = ThreadId.make("agent-push");
        const agentStack = ThreadId.make("agent-stack");
        yield* Queue.offerAll(fixture.domainEvents, [
          commandRan(agentHeredoc, "git status && echo 'then git push'", undefined, "status"),
          commandRan(ThreadId.make("unread"), "git push", undefined, "unread-push"),
          commandRan(
            agentHeredoc,
            "cat <<'EOF' > /tmp/msg && git push\nmsg\nEOF",
            undefined,
            "heredoc",
          ),
          commandRan(agentPush, "cd app && git -C . push --force-with-lease", undefined, "push"),
          commandRan(agentStack, '/bin/zsh -lc "gh stack submit --auto"', undefined, "stack"),
        ]);
        for (const [threadId, item] of [
          [ThreadId.make("unread"), "unread-push"],
          [agentHeredoc, "heredoc"],
          [agentPush, "push"],
          [agentStack, "stack"],
        ] as const) {
          const command = yield* Queue.take(fixture.reopenCommands);
          assert.isTrue(command.afterPush);
          assert.deepStrictEqual(
            [command.threadId, command.commandId],
            [threadId, `server:pr-push-checks:${threadId}:item:${threadId}:${item}`],
          );
        }
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect.each([
    {
      name: "a plain create",
      input:
        'gh pr create --base main --head feature --title "fix: 7 things" --body-file /tmp/body.md',
      output: "https://github.com/owner/repository/pull/124\n",
      linked: [124],
    },
    {
      name: "a Codex shell wrapper after a push",
      input: '/bin/zsh -lc "git push -u origin feature 2>&1 | tail -2 && gh pr create --fill"',
      output: [
        "remote: Create a pull request for 'feature' on GitHub by visiting:",
        "remote:      https://github.com/owner/repository/pull/new/feature",
        "https://github.com/owner/repository/pull/124",
      ].join("\n"),
      linked: [124],
    },
    {
      name: "an older pull request read in the same command",
      input: "gh pr view 120 --json url --jq .url && gh pr create --fill",
      output:
        "https://github.com/owner/repository/pull/120\nhttps://github.com/owner/repository/pull/124",
      linked: [124],
    },
    {
      name: "a GitLab merge request",
      input: "glab mr create --fill --yes",
      output:
        "!3 Fix the thing (feature)\n https://gitlab.com/owner/repository/-/merge_requests/3\n",
      linked: [3],
    },
    {
      name: "a create whose quoted heredoc body has a lone quote and mentions a listing command",
      input:
        'gh pr create --title "x" --body "$(cat <<\'EOF\'\nA 5" margin; see gh pr status\nuses gh api\nEOF\n)"',
      output: "https://github.com/owner/repository/pull/42",
      linked: [42],
    },
    {
      name: "a create piped from a heredoc that mentions an older pull request",
      input:
        "cat <<'EOF' | gh pr create --body-file -\nSupersedes https://github.com/owner/repository/pull/120\nbody with gh pr list\nEOF",
      output:
        "https://github.com/owner/repository/pull/120\nhttps://github.com/owner/repository/pull/124",
      linked: [124],
    },
    {
      name: "a create chained after multiple heredocs on the opener line",
      input: "diff <<'A' <<-'B' && gh pr create --fill\nB\ngh pr list\nA\n\tgh pr list\n\tB",
      output: "https://github.com/owner/repository/pull/125",
      linked: [125],
    },
    {
      name: "a create after a here-string writes its body file",
      input:
        'base64 --decode <<<VXBkYXRlCg== > /tmp/body.md\ngh pr create --repo owner/another-repository --head feature --title "Update" --body-file /tmp/body.md',
      output: "https://github.com/owner/another-repository/pull/124",
      linked: [124],
    },
    {
      name: "an escaped < before a heredoc keeps its create as data",
      input: 'printf "%s\\n" "$PR_URL" \\<<<EOF\ngh pr create --fill\nEOF',
      output: "https://github.com/owner/repository/pull/124\n<",
      linked: [],
    },
    {
      name: "a read with no create",
      input: "gh pr view 124 --json url --jq .url",
      output: "https://github.com/owner/repository/pull/124",
      linked: [],
    },
    {
      name: "a create command quoted in another program's query",
      input: `sqlite3 audit.db "select output from items where input like '%gh pr create%'"`,
      output: "https://github.com/owner/repository/pull/124",
      linked: [],
    },
    {
      name: "more URLs than create commands",
      input: "gh pr view --json url --jq .url && gh pr create --fill",
      output:
        "https://github.com/owner/repository/pull/120\nhttps://github.com/owner/repository/pull/124",
      linked: [],
    },
    {
      name: "a create beside a command that lists other pull requests",
      input: "gh pr list --json url --jq '.[].url' && gh pr create --fill > /dev/null",
      output: "https://github.com/owner/repository/pull/120",
      linked: [],
    },
  ])("links what the command created: $name", ({ input, output, linked }) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const fixture = yield* makeHarness({ snapshot: mergingSnapshot() });

      yield* Effect.gen(function* () {
        const reactor = yield* startAndSweep(fixture);
        const child = ThreadId.make("delegated-child");
        const links = yield* linksFrom(fixture, reactor, [commandRan(child, input, output)]);

        assert.deepStrictEqual(
          links.map((command) => [command.threadId, command.number, command.source]),
          linked.map((number) => [child, number, "created"]),
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("links a created pull request once its command settles, with one command id", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const fixture = yield* makeHarness({ snapshot: mergingSnapshot() });

      yield* Effect.gen(function* () {
        const reactor = yield* startAndSweep(fixture);
        const settled = commandRan(
          ThreadId.make("agent"),
          "gh pr create --fill",
          "https://github.com/owner/repository/pull/124",
        );
        assert.strictEqual(settled.type, "turn-item.updated");
        if (settled.type !== "turn-item.updated") return;

        const links = yield* linksFrom(fixture, reactor, [
          { ...settled, payload: { ...settled.payload, status: "running" } },
          settled,
          settled,
        ]);

        assert.deepStrictEqual(
          links.map((command) => command.number),
          [124, 124],
        );
        assert.strictEqual(links[0]!.commandId, links[1]!.commandId);
      }).pipe(Effect.provide(fixture.layer));
    }),
  );
});
