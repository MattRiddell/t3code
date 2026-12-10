import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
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

/** The one account that can replace `executable` or a directory on its way there. */
const replacingAccount = Effect.fn("PreviewBrowserHost.replacingAccount")(function* (
  executable: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const owners = new Map<number, number>();
  const groups = new Set<number>();
  const seen = new Set<string>();
  const pending = [executable];
  // A symlinked path and its target can each have their own owners.
  while (pending.length > 0) {
    const current = pending.pop()!;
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
      if (uid !== 0) owners.set(uid, owners.get(uid) ?? gid);
      // A sticky directory, such as /tmp, lets only an entry's owner replace it.
      const ownerOnly = info.type === "Directory" && (info.mode & 0o1000) !== 0;
      if (!ownerOnly && (info.mode & 0o002) !== 0) return "several" as const;
      // Who else writes through the group is checked once every owner is known.
      if (!ownerOnly && (info.mode & 0o020) !== 0) groups.add(gid);
    }
    // Each symlink on the way there adds the owners of its own target's directories.
    for (const parent of new Set([path.dirname(current), path.dirname(real)])) {
      if (parent !== current) pending.push(parent);
    }
  }
  const known = new Set([0, ...owners.keys()]);
  for (const gid of groups) {
    if ((yield* groupHasOthers(gid, known)) !== false) return "several" as const;
  }
  const [account] = [...owners];
  if (account === undefined) return "root" as const;
  return owners.size > 1 ? ("several" as const) : { uid: account[0], gid: account[1] };
});

/**
 * Under sudo, setup runs code from the browser cache here only, so the probes drop to the account
 * that can replace the browser. `setpriv` runs nothing unless every option applies; the `id` check
 * confirms the drop before the browser itself runs.
 */
const libraryProbe = Effect.fn("PreviewBrowserHost.libraryProbe")(function* (executable: string) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const run = (command: string, args: ReadonlyArray<string>, env?: Record<string, string>) =>
    spawner
      .string(ChildProcess.make(command, args, { stdin: "ignore", env }), { includeStderr: true })
      .pipe(
        Effect.timeout("5 seconds"),
        Effect.orElseSucceed(() => ""),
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
      const id = yield* run(SETPRIV, [...asOwner, "--", "id", "-u"], env);
      if (id.trim() !== String(account.uid)) return undefined;
    }
  }
  const probe = (args: ReadonlyArray<string>) =>
    asOwner === undefined
      ? run(args[0]!, args.slice(1))
      : run(SETPRIV, [...asOwner, "--", ...args], env);
  const loaderError = LOADER_ERROR.exec(yield* probe([executable, "--version"]))?.[1];
  if (loaderError === undefined) return [];
  const listed = [...(yield* probe(["ldd", executable])).matchAll(MISSING_LIBRARY)].map(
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
