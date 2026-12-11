import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as RequestResolver from "effect/RequestResolver";
import * as Schema from "effect/Schema";
import {
  GraphQL,
  GraphQLClient,
  GraphQLClientError,
  GraphQLGroup,
  GraphQLResolver,
} from "effect/graphql";
import * as SourceControlRateLimit from "@t3tools/source-control-core/server/SourceControlRateLimit";

import * as GitHubGraphQlClient from "./gitHubGraphQlClient.ts";
import * as GitHubRequestPolicy from "./GitHubRequestPolicy.ts";
import {
  PullRequest as TickPullRequest,
  type PullRequest as TickPullRequestShape,
  PullRequestTick,
} from "./pullRequestTick.graphql.ts";

/**
 * One document a tick: a slice read this tick answers every later caller, and each tick's document
 * also carries the slices wanted in the last few ticks. A read outside a scheduled poll takes last
 * tick's answer, no older than a poll's lag, once its group's poll has started this tick and has
 * not failed; otherwise its miss goes out on a short window of its own.
 */

/** The PR summary fields `getPullRequestSummary` reads. */
export type TickSummary = TickPullRequestShape;

/** A transport, decode or GraphQL error, or the auth middleware's policy error. */
export type TickError = GraphQLClientError.GraphQLClientError | GitHubRequestPolicy.GitHubApiError;

/** Head nodes stay `Unknown`, so one malformed node drops only itself, as before. */
const LenientPullRequestTick = GraphQL.query(PullRequestTick.name, {
  document: PullRequestTick.template!,
  variables: PullRequestTick.variables,
  result: Schema.Struct({
    repository: Schema.NullOr(
      Schema.Struct({
        pullRequests: Schema.optionalKey(
          Schema.Struct({ nodes: Schema.NullOr(Schema.Array(Schema.Unknown)) }),
        ),
        pullRequest: Schema.optionalKey(Schema.NullOr(TickPullRequest)),
      }),
    ),
  }),
});

type SliceValue = typeof LenientPullRequestTick.result.Type;
type Variables = PullRequestTick.Variables;
type PullRequestStates = NonNullable<Variables["states"]>;

/** Slice weight per document: a summary is 1, a head 1 to 20 by its nodes. */
const DOCUMENT_WEIGHT_BUDGET = 100;
/** Misses outside a scheduled poll share this window. */
const URGENT_WINDOW = "50 millis";
/** A scheduled poll's miss outside a boundary's collect window waits this long for company. */
const TICK_WINDOW = "5 seconds";
/** Slices wanted within this many ticks ride along on each tick's document. */
export const TRACKED_TICKS = 3;
/** Slices nobody wanted for this many ticks are dropped. */
const EVICT_TICKS = 6;
/** 50 default-branch lookups can each match 100 fork PRs and exceed the usual cap. */
const MAX_RESPONSE_BYTES = 16_000_000;
/** The chunk fires when its last slice joins; this only bounds a chunk that never fills. */
const CHUNK_SAFETY_DELAY = "1 minute";
/** Oldest answer a read outside a poll may reuse: the lag a scheduled poll already has. */
const REUSE_MAX_AGE_MS = Duration.toMillis(
  Duration.sum(
    SourceControlRateLimit.SCHEDULED_POLL_TICK,
    SourceControlRateLimit.SCHEDULED_POLL_RESPONSE_MARGIN,
  ),
);

interface Pending {
  readonly key: string;
  readonly urgent: boolean;
  readonly host: string;
  readonly group: string;
  readonly entries: Set<Entry>;
  allowReserve: boolean;
}

interface Entry {
  readonly key: string;
  readonly group: string;
  readonly host: string;
  readonly kind: "head" | "summary";
  readonly variables: Variables;
  wantedTick: number;
  fetched:
    | {
        readonly tick: number;
        /** Clock time before the document was sent, so reuse is bounded by age from dispatch. */
        readonly at: number;
        readonly exit: Exit.Exit<SliceValue, TickError>;
      }
    | undefined;
  inFlight: Deferred.Deferred<SliceValue, TickError> | undefined;
  pending: Pending | undefined;
  /** Bumped by `forgetHead`, so a document already in flight does not store a stale answer. */
  generation: number;
}

/** Host and credential: slices of one group may share a document. */
const groupOf = (
  host: string,
  context: Context.Context<GitHubGraphQlClient.GitHubGraphQlTarget>,
): string => JSON.stringify([host.toLowerCase(), GitHubGraphQlClient.batchKey(context)]);
const entryKeyOf = (group: string, kind: "head" | "summary", variables: Variables): string =>
  JSON.stringify([group, kind, variables]);
const pendingKeyOf = (urgent: boolean, group: string): string => JSON.stringify([urgent, group]);

const headNodeCount = (entry: Entry): number | undefined => {
  const exit = entry.fetched?.exit;
  if (exit === undefined || !Exit.isSuccess(exit)) return undefined;
  return exit.value.repository?.pullRequests?.nodes?.length ?? 0;
};

/** 25 heavy head lookups took ~7 s, so an unknown or heavy head counts as 4. */
export const weightOf = (entry: Pick<Entry, "kind" | "variables" | "fetched">): number => {
  if (entry.kind === "summary") return 1;
  const nodes = headNodeCount(entry as Entry);
  if (nodes === undefined) return entry.variables.first > 1 ? 4 : 1;
  return Math.min(20, Math.max(1, Math.ceil(nodes / 5)));
};

/** Callers' slices first, split by weight; riders fill what room is left, never a new document. */
export const pack = <A>(
  joiners: ReadonlyArray<A>,
  riders: ReadonlyArray<A>,
  weight: (entry: A) => number,
  budget: number = DOCUMENT_WEIGHT_BUDGET,
): ReadonlyArray<ReadonlyArray<A>> => {
  const chunks: Array<{ entries: Array<A>; weight: number }> = [];
  for (const joiner of joiners) {
    const w = weight(joiner);
    const last = chunks.at(-1);
    if (last !== undefined && last.weight + w <= budget) {
      last.entries.push(joiner);
      last.weight += w;
    } else {
      chunks.push({ entries: [joiner], weight: w });
    }
  }
  for (const rider of riders) {
    const w = weight(rider);
    const room = chunks.find((chunk) => chunk.weight + w <= budget);
    if (room === undefined) continue;
    room.entries.push(rider);
    room.weight += w;
  }
  return chunks.map((chunk) => chunk.entries);
};

export class GitHubPullRequestTick extends Context.Service<
  GitHubPullRequestTick,
  {
    /** The newest PRs on `head`, or null when the repository cannot be read. */
    readonly head: (input: {
      readonly host: string;
      readonly owner: string;
      readonly name: string;
      readonly head: string;
      readonly states: PullRequestStates;
      readonly first: number;
      readonly allowReserve?: boolean | undefined;
    }) => Effect.Effect<ReadonlyArray<unknown> | null, TickError>;
    /**
     * The PR's summary, or null when the repository cannot be read. A PR missing from a repository
     * GitHub did read fails as not found with `repositoryVisible`, so no credential hint is shown.
     */
    readonly summary: (input: {
      readonly host: string;
      readonly owner: string;
      readonly name: string;
      readonly number: number;
      readonly stacks: boolean;
    }) => Effect.Effect<TickSummary | null, TickError>;
    /** Drops cached answers for a head name in every repository, e.g. after a PR was opened on it. */
    readonly forgetHead: (input: {
      readonly host: string;
      readonly head: string;
    }) => Effect.Effect<void>;
  }
>()("@t3tools/source-control-github/server/GitHubPullRequestTick") {}

const make = Effect.gen(function* () {
  const scope = yield* Effect.scope;
  const client = yield* GraphQLClient.make(
    GraphQLGroup.make(LenientPullRequestTick).middleware(GitHubGraphQlClient.GitHubGraphQlAuth),
  ).pipe(Effect.provide(GitHubGraphQlClient.layer));

  const entries = new Map<string, Entry>();
  const pendings = new Map<string, Pending>();
  /** The last tick each group queued a scheduled poll document, and which: reuse needs this tick's. */
  const polledTicks = new Map<string, { readonly tick: number; readonly pending: Pending }>();
  /** A failed scheduled document unmarks its group only while the mark is still its own. */
  const unmarkPolled = (pending: Pending) => {
    if (!pending.urgent && polledTicks.get(pending.group)?.pending === pending)
      polledTicks.delete(pending.group);
  };

  const evict = (tick: number) => {
    for (const [key, entry] of entries) {
      if (entry.wantedTick < tick - EVICT_TICKS && entry.inFlight === undefined)
        entries.delete(key);
    }
  };

  // Each chunk gets its own resolver sized to it, so it is exactly one document.
  const sendChunk = (pending: Pending, chunk: ReadonlyArray<Entry>, tick: number) => {
    const resolver = GraphQLResolver.aliased(client.PullRequestTick, {
      batchKey: GitHubGraphQlClient.batchKey,
    }).pipe(RequestResolver.batchN(chunk.length), RequestResolver.setDelay(CHUNK_SAFETY_DELAY));
    const generations = chunk.map((entry) => entry.generation);
    // Taken before the document goes out, so a slow response never makes its answer look fresher.
    return Effect.flatMap(Clock.currentTimeMillis, (at) =>
      Effect.forEach(
        chunk,
        (entry) => Effect.exit(GraphQLResolver.request(entry.variables, resolver)),
        { concurrency: "unbounded" },
      ).pipe(
        GitHubGraphQlClient.call({
          host: pending.host,
          operation: chunk.some((entry) => entry.kind === "head")
            ? "listPullRequestsByHead"
            : "getPullRequestSummary",
          allowReserve: pending.allowReserve,
          maxResponseBytes: MAX_RESPONSE_BYTES,
        }),
        Effect.map((exits) => {
          // When every slice failed, the document did; only a slice's own failure is an answer.
          const answered = exits.some(Exit.isSuccess);
          // A failed scheduled document refreshed nothing: this tick's reads stop reusing last tick's.
          if (!answered) unmarkPolled(pending);
          chunk.forEach((entry, index) => {
            const exit = exits[index]!;
            if (answered && entry.generation === generations[index])
              entry.fetched = { tick, at, exit };
            const deferred = entry.inFlight;
            entry.inFlight = undefined;
            if (deferred !== undefined) Deferred.doneUnsafe(deferred, exit);
          });
        }),
      ),
    );
  };

  /**
   * A sender that stopped early (layer shutdown) or failed outside its slices must not leave its
   * callers waiting forever. Only the deferreds this sender owns are completed, so a later read's
   * document is left alone.
   */
  const release = (
    owned: ReadonlyMap<Entry, Deferred.Deferred<SliceValue, TickError>>,
    pending: Pending,
    exit: Exit.Exit<SliceValue, TickError>,
  ) =>
    Effect.sync(() => {
      for (const [entry, deferred] of owned) {
        if (entry.pending === pending) entry.pending = undefined;
        if (entry.inFlight === deferred) entry.inFlight = undefined;
        Deferred.doneUnsafe(deferred, exit);
      }
    });

  const send = Effect.fn("GitHubPullRequestTick.send")(function* (pending: Pending) {
    const claimed = new Map<Entry, Deferred.Deferred<SliceValue, TickError>>();
    yield* Effect.gen(function* () {
      yield* pending.urgent
        ? Effect.sleep(URGENT_WINDOW)
        : SourceControlRateLimit.scheduledPollBatchDelay(TICK_WINDOW);
      if (pendings.get(pending.key) === pending) pendings.delete(pending.key);
      const tick = SourceControlRateLimit.scheduledPollTickOf(yield* Clock.currentTimeMillis);
      evict(tick);
      const joiners = [...pending.entries];
      pending.entries.clear();
      if (joiners.length === 0) return;
      const riders = pending.urgent
        ? []
        : [...entries.values()].filter(
            (entry) =>
              entry.group === pending.group &&
              entry.inFlight === undefined &&
              entry.fetched?.tick !== tick &&
              entry.wantedTick >= tick - TRACKED_TICKS,
          );
      // Riders that do not fit wait for the next document.
      const chunks = pack(joiners, riders, weightOf);
      for (const entry of chunks.flat()) {
        entry.pending = undefined;
        claimed.set(entry, (entry.inFlight ??= Deferred.makeUnsafe<SliceValue, TickError>()));
      }
      // Chunks go out together, so every slice is read at the same point in each tick.
      yield* Effect.forEach(chunks, (chunk) => sendChunk(pending, chunk, tick), {
        concurrency: "unbounded",
        discard: true,
      });
    }).pipe(
      Effect.onExit((exit) => {
        if (Exit.isSuccess(exit)) return Effect.void;
        unmarkPolled(pending);
        const owned = new Map(claimed);
        for (const entry of pending.entries) {
          if (entry.pending === pending && entry.inFlight !== undefined)
            owned.set(entry, entry.inFlight);
        }
        return release(owned, pending, Exit.failCause(exit.cause));
      }),
    );
  });

  const read = Effect.fn("GitHubPullRequestTick.read")(function* (
    host: string,
    kind: Entry["kind"],
    variables: Variables,
    allowReserveInput: boolean | undefined,
  ) {
    const context = yield* Effect.context<never>();
    const interactive = yield* SourceControlRateLimit.Interactive;
    const scheduledPoll = yield* SourceControlRateLimit.ScheduledPoll;
    const now = yield* Clock.currentTimeMillis;
    const urgent = !scheduledPoll;
    const allowReserve = allowReserveInput ?? interactive;
    const tick = SourceControlRateLimit.scheduledPollTickOf(now);
    const group = groupOf(
      host,
      context as Context.Context<GitHubGraphQlClient.GitHubGraphQlTarget>,
    );
    const key = entryKeyOf(group, kind, variables);
    let entry = entries.get(key);
    if (entry === undefined) {
      entry = {
        key,
        group,
        host,
        kind,
        variables,
        wantedTick: tick,
        fetched: undefined,
        inFlight: undefined,
        pending: undefined,
        generation: 0,
      };
      entries.set(key, entry);
    }
    entry.wantedTick = tick;
    const fetched = entry.fetched;
    if (fetched?.tick === tick) return yield* fetched.exit;
    // A read outside a scheduled poll reuses last tick's answer, no older than a poll's own lag,
    // once its group's poll has started this tick, so that tick still refreshes it. A group with
    // no poll yet this tick is refreshed by the read's own short-window document, at a boundary
    // too, and that answer serves every later caller in the tick.
    const polledNow = polledTicks.get(group)?.tick === tick;
    if (
      urgent &&
      fetched?.tick === tick - 1 &&
      Exit.isSuccess(fetched.exit) &&
      polledNow &&
      now - fetched.at <= REUSE_MAX_AGE_MS
    ) {
      return fetched.exit.value;
    }
    const inFlight = entry.inFlight;
    const movable = urgent && entry.pending !== undefined && !entry.pending.urgent;
    if (inFlight !== undefined && !movable) return yield* Deferred.await(inFlight);
    // Join (or move to) this caller's kind of document for the group.
    entry.pending?.entries.delete(entry);
    const pendingKey = pendingKeyOf(urgent, group);
    let pending = pendings.get(pendingKey);
    const opened = pending === undefined;
    if (pending === undefined) {
      pending = { key: pendingKey, urgent, host, group, entries: new Set(), allowReserve: false };
      pendings.set(pendingKey, pending);
    }
    pending.entries.add(entry);
    pending.allowReserve ||= allowReserve;
    entry.pending = pending;
    // Only a scheduled read that queues its document marks the group polled; one served from
    // this tick's cache sends nothing, so it must not let other reads reuse last tick.
    if (scheduledPoll) polledTicks.set(group, { tick, pending });
    const deferred = (entry.inFlight ??= Deferred.makeUnsafe<SliceValue, TickError>());
    if (opened) yield* Effect.forkIn(send(pending), scope);
    return yield* Deferred.await(deferred);
  });

  const head: GitHubPullRequestTick["Service"]["head"] = (input) =>
    Effect.map(
      read(
        input.host,
        "head",
        {
          owner: input.owner,
          name: input.name,
          withHead: true,
          head: input.head,
          states: input.states,
          first: input.first,
          withNumber: false,
          number: 0,
          stacks: false,
        },
        input.allowReserve,
      ),
      (value) => (value.repository === null ? null : (value.repository.pullRequests?.nodes ?? [])),
    );

  const summary: GitHubPullRequestTick["Service"]["summary"] = (input) =>
    Effect.flatMap(
      read(
        input.host,
        "summary",
        {
          owner: input.owner,
          name: input.name,
          withHead: false,
          head: "",
          states: null,
          first: 1,
          withNumber: true,
          number: input.number,
          stacks: input.stacks,
        },
        undefined,
      ),
      (value) =>
        value.repository == null
          ? Effect.succeed(null)
          : value.repository.pullRequest == null
            ? Effect.fail(
                new GitHubRequestPolicy.GitHubApiNotFoundError({
                  host: input.host,
                  operation: "getPullRequestSummary",
                  repositoryVisible: true,
                }),
              )
            : Effect.succeed(value.repository.pullRequest),
    );

  const forgetHead: GitHubPullRequestTick["Service"]["forgetHead"] = (input) =>
    Effect.sync(() => {
      for (const entry of entries.values()) {
        if (
          entry.kind === "head" &&
          entry.host.toLowerCase() === input.host.toLowerCase() &&
          entry.variables.head === input.head
        ) {
          entry.fetched = undefined;
          entry.generation += 1;
        }
      }
    });

  return GitHubPullRequestTick.of({ head, summary, forgetHead });
});

export const layer = Layer.effect(GitHubPullRequestTick, make);
