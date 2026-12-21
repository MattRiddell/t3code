import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import {
  SourceControlProviderKind as SourceControlProviderKindSchema,
  type SourceControlProviderKind,
} from "@t3tools/contracts";

const FALLBACK_COOLDOWN = Duration.seconds(30);
const MAX_FALLBACK_COOLDOWN = Duration.minutes(15);

export const CredentialScope = Context.Reference<string>(
  "@t3tools/source-control-core/server/SourceControlRateLimit/CredentialScope",
  {
    defaultValue: () => "",
  },
);

/** Interactive requests may use reserved quota and bypass pauses caused by background reads. */
export const Interactive = Context.Reference<boolean>(
  "@t3tools/source-control-core/server/SourceControlRateLimit/Interactive",
  { defaultValue: () => false },
);

/** A scheduled poll nobody is waiting on: it holds its reads longer so they share one document. */
export const ScheduledPoll = Context.Reference<boolean>(
  "@t3tools/source-control-core/server/SourceControlRateLimit/ScheduledPoll",
  { defaultValue: () => false },
);

/**
 * Server-side polls tick on wall-clock multiples of this, one document a tick at the collect
 * window's end. A change shows one tick plus the response time later: 580 s leaves 20 s for the
 * response inside ten minutes, and a day holds at most 149 tick documents.
 */
export const SCHEDULED_POLL_TICK = Duration.seconds(580);

/** The response time a tick document may take while a change still shows within ten minutes. */
export const SCHEDULED_POLL_RESPONSE_MARGIN = Duration.seconds(20);

/**
 * After a tick boundary, scheduled-poll reads are held this long, so the boundary's refill, thread
 * polls and settlement sweep share one document per kind even when their git reads take seconds.
 * Every tick's documents send at the window's end, one tick apart.
 */
const SCHEDULED_POLL_BOUNDARY_COLLECT = Duration.seconds(25);

const SCHEDULED_POLL_TICK_MS = Duration.toMillis(SCHEDULED_POLL_TICK);
const SCHEDULED_POLL_BOUNDARY_COLLECT_MS = Duration.toMillis(SCHEDULED_POLL_BOUNDARY_COLLECT);

/** The index of the tick `nowMs` falls in; every reader agrees on it. */
export function scheduledPollTickOf(nowMs: number): number {
  return Math.floor(nowMs / SCHEDULED_POLL_TICK_MS);
}

/** Whether `nowMs` is inside its tick's boundary collect window, before the tick's reads send. */
export function inScheduledPollCollectWindow(nowMs: number): boolean {
  return (
    nowMs - scheduledPollTickOf(nowMs) * SCHEDULED_POLL_TICK_MS < SCHEDULED_POLL_BOUNDARY_COLLECT_MS
  );
}

/**
 * How long a scheduled-poll batch that opens at `nowMs` waits before it sends. Inside a tick's
 * collect window it waits for the window's end; a batch whose own window would cross the next
 * boundary waits for that boundary's window instead; any other batch waits `windowMs`.
 */
export function scheduledPollBatchDelayMs(nowMs: number, windowMs: number): number {
  const intoTick =
    ((nowMs % SCHEDULED_POLL_TICK_MS) + SCHEDULED_POLL_TICK_MS) % SCHEDULED_POLL_TICK_MS;
  if (intoTick < SCHEDULED_POLL_BOUNDARY_COLLECT_MS) {
    return SCHEDULED_POLL_BOUNDARY_COLLECT_MS - intoTick;
  }
  const untilBoundary = SCHEDULED_POLL_TICK_MS - intoTick;
  return untilBoundary < windowMs ? untilBoundary + SCHEDULED_POLL_BOUNDARY_COLLECT_MS : windowMs;
}

/** A batch delay for scheduled-poll resolvers, anchored to the tick boundary's collect window. */
export const scheduledPollBatchDelay = (window: Duration.Input): Effect.Effect<void> => {
  const windowMs = Duration.toMillis(window);
  return Effect.flatMap(Clock.currentTimeMillis, (nowMs) =>
    Effect.sleep(Duration.millis(scheduledPollBatchDelayMs(nowMs, windowMs))),
  );
};

interface RateLimitKey {
  readonly provider: SourceControlProviderKind;
  readonly host: string;
}

interface RateLimitLease extends RateLimitKey {
  readonly lease: number;
}

interface RateLimitEntry {
  readonly attempt: number;
  readonly generation: number;
  readonly retryAt: number;
}

export function retryHint(retryAt: number): string {
  const time = DateTime.make(retryAt);
  return Option.isSome(time) ? `Retry at ${DateTime.formatIso(time.value)}.` : "Retry later.";
}

export class SourceControlRateLimitPausedError extends Schema.TaggedError<SourceControlRateLimitPausedError>()(
  "SourceControlRateLimitPausedError",
  {
    provider: SourceControlProviderKindSchema,
    host: Schema.String,
    retryAt: Schema.Number,
    resource: Schema.optionalKey(Schema.String),
  },
) {
  get detail(): string {
    return `${this.provider} requests to ${this.host} are paused due to a rate limit. ${retryHint(this.retryAt)}`;
  }

  override get message(): string {
    return this.detail;
  }
}

export class SourceControlRateLimit extends Context.Service<
  SourceControlRateLimit,
  {
    readonly check: (
      key: RateLimitKey,
      options?: { readonly allowPaused: boolean },
    ) => Effect.Effect<number, SourceControlRateLimitPausedError>;
    readonly recordRateLimit: (
      input: RateLimitLease & { readonly retryAt?: number | undefined },
    ) => Effect.Effect<void>;
    readonly recordSuccess: (input: RateLimitLease) => Effect.Effect<void>;
  }
>()("@t3tools/source-control-core/server/SourceControlRateLimit") {}

function normalizedKey(key: RateLimitKey, scope: string): string {
  return `${key.provider}\0${key.host.trim().toLowerCase()}\0${scope}`;
}

function fallbackCooldownMs(attempt: number): number {
  return Math.min(
    Duration.toMillis(FALLBACK_COOLDOWN) * 2 ** Math.max(0, attempt - 1),
    Duration.toMillis(MAX_FALLBACK_COOLDOWN),
  );
}

export function retryAtFromHeader(value: string | undefined, now: number): number | undefined {
  if (value === undefined) return undefined;
  const normalized = value.trim();
  if (/^\d+$/u.test(normalized)) {
    const seconds = Number(normalized);
    const retryAt = now + seconds * 1_000;
    return Number.isSafeInteger(retryAt) && retryAt > now ? retryAt : undefined;
  }
  const retryAt = Date.parse(normalized);
  return Number.isFinite(retryAt) && retryAt > now ? retryAt : undefined;
}

/** @public */
export const make = Effect.gen(function* () {
  const entries = yield* Ref.make<ReadonlyMap<string, RateLimitEntry>>(new Map());

  const check: SourceControlRateLimit["Service"]["check"] = Effect.fn(
    "SourceControlRateLimit.check",
  )(function* (input, options) {
    const now = yield* Clock.currentTimeMillis;
    const key = normalizedKey(input, yield* CredentialScope);
    const entry = (yield* Ref.get(entries)).get(key);
    if (entry !== undefined && entry.retryAt > now && options?.allowPaused !== true) {
      return yield* new SourceControlRateLimitPausedError({
        provider: input.provider,
        host: input.host.trim().toLowerCase(),
        retryAt: entry.retryAt,
      });
    }
    return entry?.generation ?? 0;
  });

  const recordRateLimit: SourceControlRateLimit["Service"]["recordRateLimit"] = Effect.fn(
    "SourceControlRateLimit.recordRateLimit",
  )(function* (input) {
    const now = yield* Clock.currentTimeMillis;
    const key = normalizedKey(input, yield* CredentialScope);
    yield* Ref.update(entries, (current) => {
      const previous = current.get(key);
      if (previous !== undefined && previous.generation > input.lease) {
        if (previous.retryAt <= now && (input.retryAt === undefined || input.retryAt <= now)) {
          return current;
        }
        const retryAt =
          input.retryAt !== undefined && input.retryAt > previous.retryAt
            ? input.retryAt
            : previous.retryAt;
        if (retryAt === previous.retryAt) return current;
        const next = new Map(current);
        next.set(key, { ...previous, retryAt });
        return next;
      }

      const attempt = (previous?.attempt ?? 0) + 1;
      const proposedRetryAt =
        input.retryAt !== undefined && input.retryAt > now
          ? input.retryAt
          : now + fallbackCooldownMs(attempt);
      const retryAt =
        previous !== undefined && previous.retryAt > now
          ? Math.max(previous.retryAt, proposedRetryAt)
          : proposedRetryAt;
      const next = new Map(current);
      next.set(key, {
        attempt,
        generation: Math.max(previous?.generation ?? 0, input.lease) + 1,
        retryAt,
      });
      return next;
    });
  });

  const recordSuccess: SourceControlRateLimit["Service"]["recordSuccess"] = Effect.fn(
    "SourceControlRateLimit.recordSuccess",
  )(function* (input) {
    const now = yield* Clock.currentTimeMillis;
    const key = normalizedKey(input, yield* CredentialScope);
    yield* Ref.update(entries, (current) => {
      const previous = current.get(key);
      if (previous === undefined || previous.generation !== input.lease || previous.retryAt > now) {
        return current;
      }
      const next = new Map(current);
      next.set(key, { attempt: 0, generation: previous.generation, retryAt: 0 });
      return next;
    });
  });

  return SourceControlRateLimit.of({ check, recordRateLimit, recordSuccess });
});

export const layer = Layer.effect(SourceControlRateLimit, make);
