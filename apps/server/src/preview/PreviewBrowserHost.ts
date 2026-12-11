import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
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
// Both by absolute path: the caller's PATH may name programs of its own.
const SETPRIV = "/usr/bin/setpriv";
const GETFACL = "/usr/bin/getfacl";
/** The one variable in a dropped probe's environment, so that it finds the system's `id` and `ldd`. */
const SYSTEM_PATH = "/usr/sbin:/usr/bin:/sbin:/bin";
/** One entry of an access list as `getfacl -n` prints it: a class, a number where it names one, and what it lets. */
const ACL_ENTRY = /^(user|group|mask|other)(?::([^:\s]*))?:([r-][w-][x-])(?:\s|$)/;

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

/** Who an account is to Linux: a user id and a group id. */
type SudoAccount = { readonly uid: number; readonly gid: number };

/**
 * The account sudo came from. Setup keeps the browser in that account's cache (see
 * `setupBaseDir`), so the browser is its code. An id that is not a positive number, or an account
 * that is root, leaves nobody to probe as.
 */
const sudoAccount = Effect.gen(function* () {
  const env = yield* HostProcess.Environment;
  const id = (value: string | undefined) =>
    value !== undefined && /^[1-9]\d{0,9}$/.test(value) ? Number(value) : Number.NaN;
  const uid = id(env.SUDO_UID);
  const gid = id(env.SUDO_GID);
  // Linux keeps an id in 32 bits, and root's is 0, which leaves no account.
  return uid > 0 && uid < 2 ** 32 && gid > 0 && gid < 2 ** 32 ? { uid, gid } : undefined;
}).pipe(Effect.withSpan("PreviewBrowserHost.sudoAccount"));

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

/**
 * The accounts outside root that belong to group `gid`, or undefined where that is unknown. Only
 * the local lists say who is in a group, so a host that keeps its accounts elsewhere leaves the
 * members open. So does a group or member the lists do not resolve to ids.
 */
const groupMembers = Effect.fn("PreviewBrowserHost.groupMembers")(function* (gid: number) {
  if (!(yield* localAccountsOnly())) return undefined;
  const fs = yield* FileSystem.FileSystem;
  const read = (file: string) => fs.readFileString(file).pipe(Effect.option);
  const [groupList, passwdList] = yield* Effect.all([read("/etc/group"), read("/etc/passwd")]);
  if (Option.isNone(groupList) || Option.isNone(passwdList)) return undefined;
  const uids = new Map<string, number>();
  const members = new Set<number>();
  for (const line of passwdList.value.split("\n")) {
    const [name, , uid, primary] = line.split(":");
    if (name === undefined || uid === undefined) continue;
    const id = Number(uid);
    // A name that two records give different ids could log in as either account.
    const known = uids.get(name);
    if (known !== undefined && known !== id) return undefined;
    uids.set(name, id);
    // An account writes with the group it logs in with.
    if (primary === String(gid) && id !== 0) members.add(id);
  }
  // A lookup answers with the first record of the group, but each record's members belong to it.
  const records = groupList.value.split("\n").filter((line) => line.split(":")[2] === String(gid));
  if (records.length === 0) return undefined;
  for (const record of records) {
    for (const name of (record.split(":")[3] ?? "").split(",")) {
      if (name === "") continue;
      // A member the account list does not name could be any account.
      const member = uids.get(name);
      if (member === undefined) return undefined;
      if (member !== 0) members.add(member);
    }
  }
  return members;
});

/**
 * The accounts and groups that may write through the group class of one path, from what
 * `getfacl -n` prints for it: an entry with write counts where the mask, if there is one, lets it.
 * A line this cannot read answers undefined, as does a listing without the mode's three classes,
 * which `getfacl` states with every listing. Entries for what a directory holds apply only later.
 */
const groupWriters = (listing: string) => {
  const users = new Set<number>();
  const groups = new Set<number | undefined>();
  const classes = new Set<string>();
  let mask: string | undefined;
  for (const line of listing.split("\n")) {
    if (line === "" || line.startsWith("#") || line.startsWith("default:")) continue;
    const entry = ACL_ENTRY.exec(line);
    if (entry === null) return undefined;
    const kind = entry[1]!;
    const name = entry[2] ?? "";
    const permissions = entry[3]!;
    if (name === "") classes.add(kind);
    if (kind === "mask") mask = permissions;
    if (!permissions.includes("w")) continue;
    if (!/^\d*$/.test(name)) return undefined;
    if (kind === "user") {
      if (name !== "") users.add(Number(name));
    } else if (kind === "group") groups.add(name === "" ? undefined : Number(name));
  }
  if (!(classes.has("user") && classes.has("group") && classes.has("other"))) return undefined;
  // A mask takes back what it does not let.
  if (mask?.includes("w") === false) return { users: new Set<number>(), groups: new Set<number>() };
  return { users, groups };
};

/**
 * Whether no account outside root and `account` may write through the group class of `path`, which
 * its access list names: each group with no member outside them, and each named account one of
 * them. Root runs `getfacl` here, by absolute path and with no variable but the system's path. A
 * check that fails or cannot be read answers false.
 */
const groupClassIsTheirs = Effect.fn("PreviewBrowserHost.groupClassIsTheirs")(function* (
  path: string,
  gid: number,
  account: SudoAccount,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const check = yield* Effect.gen(function* () {
    const handle = yield* spawner.spawn(
      ChildProcess.make(GETFACL, ["-n", "--", path], {
        stdin: "ignore",
        stderr: "ignore",
        env: { PATH: SYSTEM_PATH },
      }),
    );
    return {
      listing: yield* Stream.mkString(Stream.decodeText(handle.stdout)),
      succeeded: (yield* handle.exitCode) === 0,
    };
  }).pipe(
    Effect.scoped,
    Effect.timeout("5 seconds"),
    Effect.orElseSucceed(() => undefined),
  );
  if (check === undefined || !check.succeeded) return false;
  const writers = groupWriters(check.listing);
  if (writers === undefined) return false;
  if ([...writers.users].some((uid) => uid !== 0 && uid !== account.uid)) return false;
  for (const group of writers.groups) {
    // A group the list gives no number for is the one that owns the path.
    const members = yield* groupMembers(group ?? gid);
    if (members === undefined || [...members].some((uid) => uid !== account.uid)) return false;
  }
  return true;
});

/**
 * What belongs to only root and `account` at `path`: a directory or a regular file, never a link,
 * that one of them owns and that no other account may write: neither other nor, through the group
 * class, a group or named account with a member outside them. Below a directory, each entry must
 * pass too. A path that cannot be read shows nothing.
 */
const theirs: (
  path: string,
  account: SudoAccount,
  contents: boolean,
) => Effect.Effect<
  FileSystem.File.Type | undefined,
  never,
  FileSystem.FileSystem | ChildProcessSpawner.ChildProcessSpawner
> = Effect.fn("PreviewBrowserHost.theirs")(function* (path, account, contents) {
  const fs = yield* FileSystem.FileSystem;
  const info = yield* fs.lstat(path).pipe(Effect.option);
  if (Option.isNone(info)) return undefined;
  const { type, mode, uid, gid } = info.value;
  if (type !== "Directory" && type !== "File") return undefined;
  if (Option.isNone(uid) || (uid.value !== 0 && uid.value !== account.uid)) return undefined;
  // Other accounts write wherever other may.
  if ((mode & 0o002) !== 0) return undefined;
  // A program that raises its own privileges runs as root whoever starts it.
  if (type === "File" && (mode & 0o6000) !== 0) return undefined;
  // The mode's group bits limit the whole group class: an owning group's permissions, or the mask
  // of an access list. Where they let write, only the access list says who else that adds.
  if ((mode & 0o020) !== 0) {
    if (Option.isNone(gid) || !(yield* groupClassIsTheirs(path, gid.value, account))) {
      return undefined;
    }
  }
  if (type === "File" || !contents) return type;
  const names = yield* fs.readDirectory(path).pipe(Effect.option);
  if (Option.isNone(names)) return undefined;
  // The browser loads code from beside it, so each entry must pass too.
  for (const name of names.value) {
    // The root directory joins a name without a second slash.
    const below = path === "/" ? `/${name}` : `${path}/${name}`;
    if ((yield* theirs(below, account, true)) === undefined) return undefined;
  }
  return type;
});

/**
 * Whether only root and `account` can change the browser at an absolute `executable` and each file
 * it may load from beside it.
 */
const theirsAlone = Effect.fn("PreviewBrowserHost.theirsAlone")(function* (
  executable: string,
  account: SudoAccount,
) {
  if (!executable.startsWith("/")) return false;
  const steps = executable.slice(1).split("/");
  // Each directory the kernel passes through on the way to the browser, the root directory first.
  // The last holds the browser, so each of its entries must pass too. The walk stops at the first
  // that fails, before it follows a link into somewhere that does not answer.
  const directories = [
    "/",
    ...Array.from(
      { length: steps.length - 1 },
      (_, index) => `/${steps.slice(0, index + 1).join("/")}`,
    ),
  ];
  const last = directories.length - 1;
  for (const [index, directory] of directories.entries()) {
    if ((yield* theirs(directory, account, index === last)) !== "Directory") return false;
  }
  // The program itself is read once more, last: it is what the probe runs.
  return (yield* theirs(executable, account, false)) === "File";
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
 * Under sudo, setup runs code from the browser cache here only as the account sudo came from, and
 * only where root and that account alone can change the browser and each file beside it. `setpriv`
 * runs nothing unless every option applies; the `id` check confirms the drop before the browser
 * runs.
 */
const libraryProbe = Effect.fn("PreviewBrowserHost.libraryProbe")(function* (executable: string) {
  const run = (command: string, args: ReadonlyArray<string>, env?: Record<string, string>) =>
    runProgram(command, args, env).pipe(
      Effect.scoped,
      Effect.timeout("5 seconds"),
      Effect.orElseSucceed(() => ({ output: "", succeeded: false })),
    );
  let asAccount: ReadonlyArray<string> | undefined;
  let env: Record<string, string> | undefined;
  if ((yield* HostProcess.UserId) === 0) {
    const account = yield* sudoAccount;
    if (account === undefined || !(yield* theirsAlone(executable, account))) return undefined;
    // No program of the probe may raise its own privileges again: a set-id bit or a file
    // capability on the way would apply to whoever runs it.
    asAccount = [
      `--reuid=${account.uid}`,
      `--regid=${account.gid}`,
      "--clear-groups",
      "--no-new-privs",
    ];
    // A dropped probe inherits nothing of root's environment, which may carry credentials.
    env = { PATH: SYSTEM_PATH };
    // Root's group is a privilege of its own, so the drop must have applied both ids.
    const id = yield* run(SETPRIV, [...asAccount, "--", "id"], env);
    if (/\buid=(\d+)/.exec(id.output)?.[1] !== String(account.uid)) return undefined;
    if (/\bgid=(\d+)/.exec(id.output)?.[1] !== String(account.gid)) return undefined;
  }
  const probe = (args: ReadonlyArray<string>) =>
    asAccount === undefined
      ? run(args[0]!, args.slice(1))
      : run(SETPRIV, [...asAccount, "--", ...args], env);
  const version = yield* probe([executable, "--version"]);
  const loaderError = LOADER_ERROR.exec(version.output)?.[1];
  if (loaderError === undefined) {
    // A dropped probe that could not run the browser leaves the missing libraries unknown, so
    // setup installs all of them.
    return asAccount !== undefined && !version.succeeded ? undefined : [];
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
