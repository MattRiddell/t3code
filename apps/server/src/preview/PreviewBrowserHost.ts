import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

export const SETUP_SUBCOMMAND = "browser setup";

export const NO_SANDBOX_SIGNATURE = "No usable sandbox";
/** What chrome-headless-shell prints itself when started sandboxed as root. */
const ROOT_SANDBOX_SIGNATURE = "Running as root without --no-sandbox";

export const sandboxDisabled = (env: Readonly<Record<string, string | undefined>>) =>
  env.T3CODE_SERVER_BROWSER_SANDBOX === "0";

/** Set on Ubuntu 23.10+: unprivileged user namespaces need an AppArmor profile. */
const USERNS_RESTRICTION = "/proc/sys/kernel/apparmor_restrict_unprivileged_userns";
export const APPARMOR_PROFILE_PATH = "/etc/apparmor.d/t3-chrome-headless-shell";

/** Match Ubuntu's Chrome profile; unconfined adds nothing beyond userns. */
export const APPARMOR_PROFILE = `# Written by \`t3 browser setup\`: lets T3 Code's headless browser use Chrome's sandbox.
abi <abi/4.0>,
include <tunables/global>

profile t3-chrome-headless-shell /**/tools/chrome-headless-shell/*/*/chrome-headless-shell flags=(unconfined) {
  userns,

  include if exists <local/t3-chrome-headless-shell>
}
`;

/** Ubuntu 24.04 and Debian 13 use some t64 library names; choose names available through apt. */
export const DEBIAN_PACKAGES: ReadonlyArray<ReadonlyArray<string>> = [
  ["libnss3"],
  ["libglib2.0-0t64", "libglib2.0-0"],
  ["libatk1.0-0t64", "libatk1.0-0"],
  ["libatk-bridge2.0-0t64", "libatk-bridge2.0-0"],
  ["libatspi2.0-0t64", "libatspi2.0-0"],
  ["libdbus-1-3"],
  ["libx11-6"],
  ["libxcb1"],
  ["libxcomposite1"],
  ["libxdamage1"],
  ["libxext6"],
  ["libxfixes3"],
  ["libxrandr2"],
  ["libxkbcommon0"],
  ["libgbm1"],
  ["libasound2t64", "libasound2"],
  ["libexpat1"],
];

export class PreviewBrowserSandboxError extends Schema.TaggedError<PreviewBrowserSandboxError>()(
  "PreviewBrowserSandboxError",
  { setupCommand: Schema.String },
) {
  override get message(): string {
    return `This host blocks the sandbox T3's browser runs in (AppArmor on Ubuntu 23.10+). Run \`${this.setupCommand}\` on the host once to allow it, then try again.`;
  }
}

export class PreviewBrowserLibrariesError extends Schema.TaggedError<PreviewBrowserLibrariesError>()(
  "PreviewBrowserLibrariesError",
  { setupCommand: Schema.String, libraries: Schema.Array(Schema.String) },
) {
  override get message(): string {
    return `This host is missing libraries T3's browser needs (${this.libraries.join(", ")}). Run \`${this.setupCommand}\` on the host to install them, then try again.`;
  }
}

/** Chrome will not start its sandbox as root (crbug.com/638180), which no host setup fixes. */
export class PreviewBrowserRootError extends Schema.TaggedError<PreviewBrowserRootError>()(
  "PreviewBrowserRootError",
  {},
) {
  override get message(): string {
    return "T3 server is running as root; Chrome's sandbox cannot start. Run T3 as a nonroot user. Otherwise set `T3CODE_SERVER_BROWSER_SANDBOX=0` in the T3 server's environment and restart the server; this disables Chrome's sandbox. Manual: `T3CODE_SERVER_BROWSER_SANDBOX=0 t3 serve`. Systemd: add `Environment=T3CODE_SERVER_BROWSER_SANDBOX=0` under `[Service]`, reload systemd, then restart the service. `t3 browser setup` cannot fix root sandboxing.";
  }
}

export type PreviewBrowserHostError =
  | PreviewBrowserSandboxError
  | PreviewBrowserLibrariesError
  | PreviewBrowserRootError;

const MISSING_LIBRARY = /^\s*(\S+) => not found$/gm;
const LOADER_ERROR = /error while loading shared libraries: ([^:\s]+)/;
const SETPRIV = "setpriv";

export const diagnoseLaunchFailure = Effect.fn("PreviewBrowserHost.diagnoseLaunchFailure")(
  function* (input: {
    readonly executable: string;
    readonly output: string;
    readonly setupCommand: string;
  }) {
    const { setupCommand } = input;
    if (input.output.includes(ROOT_SANDBOX_SIGNATURE)) return new PreviewBrowserRootError();
    if (input.output.includes(NO_SANDBOX_SIGNATURE)) {
      // Playwright reports Chrome's refusal to sandbox as root as a sandbox failure too.
      return (yield* HostProcess.UserId) === 0
        ? new PreviewBrowserRootError()
        : new PreviewBrowserSandboxError({ setupCommand });
    }
    if ((yield* HostProcess.Platform) !== "linux") return undefined;
    const libraries = yield* libraryProbe(input.executable);
    return libraries === undefined || libraries.length === 0
      ? undefined
      : new PreviewBrowserLibrariesError({ setupCommand, libraries });
  },
);

/**
 * Whether an account outside `known` belongs to group `gid`. Only the local lists say who is in a
 * group, so a host that keeps its accounts elsewhere answers undefined.
 */
const groupHasOthers = Effect.fn("PreviewBrowserHost.groupHasOthers")(function* (
  gid: number,
  known: ReadonlySet<number>,
) {
  const fs = yield* FileSystem.FileSystem;
  const read = (file: string) => fs.readFileString(file).pipe(Effect.option);
  const [groupList, passwdList] = yield* Effect.all([read("/etc/group"), read("/etc/passwd")]);
  if (Option.isNone(groupList) || Option.isNone(passwdList)) return undefined;
  const group = groupList.value.split("\n").find((line) => line.split(":")[2] === String(gid));
  if (group === undefined) return undefined;
  const uids = new Map<string, number>();
  for (const line of passwdList.value.split("\n")) {
    const [name, , uid, primary] = line.split(":");
    if (name === undefined || uid === undefined) continue;
    uids.set(name, Number(uid));
    if (primary === String(gid) && !known.has(Number(uid))) return true;
  }
  for (const name of (group.split(":")[3] ?? "").split(",")) {
    const uid = uids.get(name);
    if (name !== "" && (uid === undefined || !known.has(uid))) return true;
  }
  return false;
});

/** Where `nss-systemd` reads accounts and group memberships dropped in as files. */
const USERDB_DIRECTORIES = ["/etc/userdb", "/run/userdb", "/run/host/userdb"];

/** The sources a `nsswitch.conf` line names, without its `[STATUS=ACTION]` tokens. */
const nameSources = (config: string, database: string) =>
  (
    config
      .split("\n")
      .map((line) => line.replace(/#.*$/, "").trim().split(":"))
      .find((fields) => fields[0]?.trim() === database)
      ?.slice(1)
      .join(":")
      .match(/\S+/g) ?? []
  ).filter((source) => !source.startsWith("["));

/**
 * Whether the local lists name every account and group, which a host that also asks a directory
 * server cannot promise. `systemd` may follow `files`: it adds accounts that exist only while
 * their service runs, and more only through the drop-in directories.
 */
const localAccountsOnly = Effect.fn("PreviewBrowserHost.localAccountsOnly")(function* () {
  const fs = yield* FileSystem.FileSystem;
  const config = yield* fs.readFileString("/etc/nsswitch.conf").pipe(Effect.option);
  if (Option.isNone(config)) return false;
  for (const database of ["passwd", "group"]) {
    const sources = nameSources(config.value, database);
    if (
      !sources.includes("files") ||
      sources.some((source) => source !== "files" && source !== "systemd")
    ) {
      return false;
    }
  }
  for (const directory of USERDB_DIRECTORIES) {
    if (yield* fs.exists(directory).pipe(Effect.orElseSucceed(() => true))) return false;
  }
  return true;
});

/** The group the local account `uid` logs in with, which need not be the group of its files. */
const primaryGroup = Effect.fn("PreviewBrowserHost.primaryGroup")(function* (uid: number) {
  const fs = yield* FileSystem.FileSystem;
  const passwd = yield* fs.readFileString("/etc/passwd").pipe(Effect.option);
  if (Option.isNone(passwd)) return undefined;
  for (const line of passwd.value.split("\n")) {
    const [id, gid] = line.split(":").slice(2);
    if (id === String(uid) && gid !== undefined && /^\d+$/.test(gid)) return Number(gid);
  }
  return undefined;
});

/** The one account that can replace `executable` or a directory on its way there. */
const replacingAccount = Effect.fn("PreviewBrowserHost.replacingAccount")(function* (
  executable: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const owners = new Set<number>();
  const groups = new Set<number>();
  const seen = new Set<string>();
  const pending = [executable];
  // A symlink on the way there and its target can each have their own owners.
  while (pending.length > 0) {
    const current = pending.pop()!;
    const entry = yield* fs.lstat(current).pipe(Effect.orElseSucceed(() => undefined));
    if (entry === undefined) return "several" as const;
    const real = yield* fs.realPath(current).pipe(Effect.orElseSucceed(() => undefined));
    if (real === undefined) return "several" as const;
    if (!seen.has(real)) {
      seen.add(real);
      const info = yield* fs.stat(real).pipe(Effect.orElseSucceed(() => undefined));
      if (info === undefined || Option.isNone(info.uid) || Option.isNone(info.gid)) {
        return "several" as const;
      }
      const uid = info.uid.value;
      const gid = info.gid.value;
      if (uid !== 0) owners.add(uid);
      // A sticky directory, such as /tmp, lets only an entry's owner replace it.
      const ownerOnly = info.type === "Directory" && (info.mode & 0o1000) !== 0;
      if (!ownerOnly && (info.mode & 0o002) !== 0) return "several" as const;
      // Who else writes through the group is checked once every owner is known.
      if (!ownerOnly && (info.mode & 0o020) !== 0) groups.add(gid);
    }
    // A link points at a path of its own, whose directories also lead to the browser.
    if (entry.type === "SymbolicLink") {
      // Only its owner may re-point a link that sits in a sticky directory, such as /tmp.
      if (Option.isNone(entry.uid)) return "several" as const;
      if (entry.uid.value !== 0) owners.add(entry.uid.value);
      const target = yield* fs.readLink(current).pipe(Effect.orElseSucceed(() => undefined));
      if (target === undefined) return "several" as const;
      const link = path.resolve(path.dirname(current), target);
      if (!seen.has(link)) pending.push(link);
    }
    for (const parent of new Set([path.dirname(current), path.dirname(real)])) {
      if (parent !== current) pending.push(parent);
    }
  }
  const known = new Set([0, ...owners]);
  // The local lists cannot show a member that a host keeps outside them.
  if (groups.size > 0 && !(yield* localAccountsOnly())) return "several" as const;
  for (const gid of groups) {
    if ((yield* groupHasOthers(gid, known)) !== false) return "several" as const;
  }
  const [uid] = owners;
  if (uid === undefined) return "root" as const;
  if (owners.size > 1) return "several" as const;
  const gid = yield* primaryGroup(uid);
  // Root's group is a privilege of its own, so no probe runs with it.
  return gid === undefined || gid === 0 ? ("several" as const) : { uid, gid };
});

/** A program's output together with its errors, and whether it exited cleanly. */
const runProgram = Effect.fn("PreviewBrowserHost.runProgram")(function* (
  command: string,
  args: ReadonlyArray<string>,
  env?: Record<string, string>,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const handle = yield* spawner.spawn(ChildProcess.make(command, args, { stdin: "ignore", env }));
  const output = yield* Stream.mkString(Stream.decodeText(handle.all));
  return { output, succeeded: (yield* handle.exitCode) === 0 };
});

/**
 * Under sudo, setup runs code from the browser cache here only, so the probes drop to the account
 * that can replace the browser. `setpriv` runs nothing unless every option applies; the `id` check
 * confirms the drop before the browser itself runs.
 */
const libraryProbe = Effect.fn("PreviewBrowserHost.libraryProbe")(function* (executable: string) {
  const run = (command: string, args: ReadonlyArray<string>, env?: Record<string, string>) =>
    runProgram(command, args, env).pipe(
      Effect.scoped,
      Effect.timeout("5 seconds"),
      Effect.orElseSucceed(() => ({ output: "", succeeded: false })),
    );
  let asOwner: ReadonlyArray<string> | undefined;
  let env: Record<string, string> | undefined;
  if ((yield* HostProcess.UserId) === 0) {
    const account = yield* replacingAccount(executable);
    if (account === "several") return undefined;
    if (account !== "root") {
      asOwner = [`--reuid=${account.uid}`, `--regid=${account.gid}`, "--clear-groups"];
      // A dropped probe inherits nothing of root's environment, which may carry credentials.
      env = { PATH: (yield* HostProcess.Environment).PATH ?? "/usr/bin:/bin" };
      // Root's group is a privilege of its own, so the drop must have applied both ids.
      const id = yield* run(SETPRIV, [...asOwner, "--", "id"], env);
      if (/\buid=(\d+)/.exec(id.output)?.[1] !== String(account.uid)) return undefined;
      if (/\bgid=(\d+)/.exec(id.output)?.[1] !== String(account.gid)) return undefined;
    }
  }
  const probe = (args: ReadonlyArray<string>) =>
    asOwner === undefined
      ? run(args[0]!, args.slice(1))
      : run(SETPRIV, [...asOwner, "--", ...args], env);
  const version = yield* probe([executable, "--version"]);
  const loaderError = LOADER_ERROR.exec(version.output)?.[1];
  if (loaderError === undefined) {
    // A dropped probe that could not run the browser leaves the missing libraries unknown, so
    // setup installs all of them.
    return asOwner !== undefined && !version.succeeded ? undefined : [];
  }
  const listed = [...(yield* probe(["ldd", executable])).output.matchAll(MISSING_LIBRARY)].map(
    (match) => match[1]!,
  );
  return listed.length > 0 ? listed : [loaderError];
});

/** Detect missing libraries with --version; ldd can report misses that NixOS nix-ld provides. */
export const missingLibraries = Effect.fn("PreviewBrowserHost.missingLibraries")(function* (
  executable: string,
) {
  // Setup cannot tell which are missing without an account to probe as, so it installs all.
  return (yield* libraryProbe(executable)) ?? DEBIAN_PACKAGES.map((names) => names[0]!);
});

export const usernsRestricted = Effect.gen(function* () {
  if ((yield* HostProcess.Platform) !== "linux") return false;
  const fs = yield* FileSystem.FileSystem;
  return yield* fs.readFileString(USERNS_RESTRICTION).pipe(
    Effect.map((value) => value.trim() === "1"),
    Effect.orElseSucceed(() => false),
  );
}).pipe(Effect.withSpan("PreviewBrowserHost.usernsRestricted"));

/** A profile on disk can still be unloaded; only a failed launch shows that without root. */
export const sandboxBlocked = Effect.gen(function* () {
  if (!(yield* usernsRestricted)) return false;
  const fs = yield* FileSystem.FileSystem;
  return !(yield* fs.exists(APPARMOR_PROFILE_PATH).pipe(Effect.orElseSucceed(() => false)));
}).pipe(Effect.withSpan("PreviewBrowserHost.sandboxBlocked"));
