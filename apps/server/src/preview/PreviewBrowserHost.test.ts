import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PlatformError from "effect/PlatformError";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/process";

import * as PreviewBrowserHost from "./PreviewBrowserHost.ts";
// What `ldd` printed for the pinned headless shell in a bare debian:trixie-slim container.
const LDD_IN_BARE_DEBIAN = `\tlinux-vdso.so.1 (0x00007ffd2d1f8000)
\tlibdl.so.2 => /lib/x86_64-linux-gnu/libdl.so.2 (0x00007f0c1b6a1000)
\tlibglib-2.0.so.0 => not found
\tlibnss3.so => not found
\tlibX11.so.6 => not found
\tlibc.so.6 => /lib/x86_64-linux-gnu/libc.so.6 (0x00007f0c1b53f000)
`;

// Chrome's own abort on Ubuntu 26.04 with unprivileged user namespaces restricted.

const LOADER_ERROR =
  "chrome-headless-shell: error while loading shared libraries: libglib-2.0.so.0: cannot open shared object file: No such file or directory";
const CACHE = "/home/me/.t3/tools/chrome-headless-shell";
const DIRECTORY = `${CACHE}/linux64/154`;
const EXECUTABLE = `${DIRECTORY}/chrome-headless-shell`;
const LIBRARY = `${DIRECTORY}/libvk_swiftshader.so`;
// A dropped probe gets one variable, its programs come from where the system keeps them, and none
// of them may raise its privileges again.
const PATH_ONLY = "PATH=/usr/sbin:/usr/bin:/sbin:/bin";
const dropped = (gid: number) =>
  `${PATH_ONLY} /usr/bin/setpriv --reuid=1000 --regid=${gid} --clear-groups --no-new-privs --`;
const AS_ME = dropped(1000);
const ID_AS_ME = "uid=1000(me) gid=1000(me) groups=1000(me)\n";
const MISSING = ["libglib-2.0.so.0", "libnss3.so", "libX11.so.6"];
const PLAIN = [`${EXECUTABLE} --version`, `ldd ${EXECUTABLE}`];
const DROPPED = [`${AS_ME} id`, `${AS_ME} ${EXECUTABLE} --version`, `${AS_ME} ldd ${EXECUTABLE}`];
// What root asks for a path's access list: by absolute path, with the same one variable.
const acl = (path: string) => `${PATH_ONLY} /usr/bin/getfacl -n -- ${path}`;
// What setup installs when it cannot tell which libraries are missing.
const ALL = PreviewBrowserHost.DEBIAN_PACKAGES.map((names) => names[0]);

/** One path as `lstat` shows it. What is left out is root's, root's group, a directory, and `755`. */
type Entry = {
  readonly type?: FileSystem.File.Type;
  readonly uid?: number;
  readonly gid?: number;
  readonly mode?: number;
};

/** The cache of a browser 154, made by the account under its home. */
const ACCOUNTS_CACHE: Readonly<Record<string, Entry>> = {
  "/": {},
  "/home": {},
  "/home/me": { uid: 1000 },
  "/home/me/.t3": { uid: 1000, mode: 0o700 },
  "/home/me/.t3/tools": { uid: 1000 },
  [CACHE]: { uid: 1000 },
  [`${CACHE}/linux64`]: { uid: 1000 },
  [DIRECTORY]: { uid: 1000 },
  [EXECUTABLE]: { uid: 1000, type: "File" },
  [LIBRARY]: { uid: 1000, type: "File" },
  [`${DIRECTORY}/icudtl.dat`]: { uid: 1000, type: "File", mode: 0o644 },
  [`${DIRECTORY}/locales`]: { uid: 1000 },
  [`${DIRECTORY}/locales/en-US.pak`]: { uid: 1000, type: "File", mode: 0o644 },
};

// The host's local lists: the account, a second one, and a group with both.
const NSSWITCH = "/etc/nsswitch.conf";
const PASSWD = "/etc/passwd";
const GROUPS = "/etc/group";
const LOCAL_LISTS = {
  [NSSWITCH]: "passwd: files\ngroup: files\n",
  [PASSWD]:
    "root:x:0:0:root:/root:/bin/bash\nme:x:1000:1000::/home/me:/bin/bash\nsam:x:1001:1001::/home/sam:/bin/bash\n",
  [GROUPS]: "root:x:0:\nme:x:1000:\nsam:x:1001:\ndevs:x:1002:me,sam\n",
};

/** What `getfacl -n` prints for a path without an access list: the mode's three classes. */
const baseList = (path: string, entry: Entry | undefined) => {
  const mode = entry?.mode ?? 0o755;
  const line = (kind: string, bits: number) =>
    `${kind}::${bits & 4 ? "r" : "-"}${bits & 2 ? "w" : "-"}${bits & 1 ? "x" : "-"}`;
  return [
    `# file: ${path}`,
    "# owner: 0",
    `# group: ${entry?.gid ?? 0}`,
    line("user", mode >> 6),
    line("group", (mode >> 3) & 7),
    line("other", mode & 7),
    "",
    "",
  ].join("\n");
};

/** A host where each program prints what the output states and exits as the browser would. */
const hostReporting = (output: {
  readonly version: string;
  readonly versionExit?: number;
  readonly ldd: string;
  readonly id?: string;
  /** What `getfacl` prints for a path, and how it exits. */
  readonly getfacl?: (path: string) => { readonly text: string; readonly exit: number };
}) => {
  const commands: Array<string> = [];
  const spawner = ChildProcessSpawner.make((command) =>
    Effect.suspend(() => {
      const {
        command: name,
        args,
        options,
      } = command as unknown as {
        readonly command: string;
        readonly args: ReadonlyArray<string>;
        readonly options: { readonly env?: Record<string, string | undefined> };
      };
      commands.push(
        [
          ...Object.entries(options.env ?? {}).map(([key, value]) => `${key}=${value}`),
          name,
          ...args,
        ].join(" "),
      );
      // A dropped probe reaches the program that follows `--`.
      const [program, ...rest] =
        name === "/usr/bin/setpriv" ? args.slice(args.indexOf("--") + 1) : [name, ...args];
      // Root's own checks name one path.
      const list = program === "/usr/bin/getfacl" ? output.getfacl?.(rest.at(-1) ?? "") : undefined;
      const text =
        list?.text ??
        (program === "id"
          ? (output.id ?? ID_AS_ME)
          : program === "ldd"
            ? output.ldd
            : output.version);
      // A loader error means the browser never started, which is exit 127.
      const exit = ChildProcessSpawner.ExitCode(
        list?.exit ?? output.versionExit ?? (text === LOADER_ERROR ? 127 : 0),
      );
      const printed = new TextEncoder().encode(text);
      return Effect.succeed(
        ChildProcessSpawner.makeHandle({
          pid: ChildProcessSpawner.ProcessId(1),
          exitCode: Effect.succeed(exit),
          exitStatus: Effect.succeed({ _tag: "Exited", code: exit }),
          isRunning: Effect.succeed(false),
          kill: () => Effect.void,
          unref: Effect.succeed(Effect.void),
          stdin: Sink.drain,
          stdout: Stream.make(printed),
          stderr: Stream.empty,
          all: Stream.make(printed),
          getInputFd: () => Sink.drain,
          getOutputFd: () => Stream.empty,
        }),
      );
    }),
  );
  return { spawner, commands };
};

const diagnose = (input: {
  platform: NodeJS.Platform;
  output: string;
  ldd: string;
  version?: string;
  versionExit?: number;
  uid?: number;
}) => {
  const { spawner, commands } = hostReporting({
    ldd: input.ldd,
    version: input.version ?? LOADER_ERROR,
    ...(input.versionExit === undefined ? {} : { versionExit: input.versionExit }),
  });
  return PreviewBrowserHost.diagnoseLaunchFailure({
    executable: EXECUTABLE,
    output: input.output,
    setupCommand: "sudo t3 browser setup",
  }).pipe(
    Effect.provide(FileSystem.layerNoop({})),
    Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    Effect.provideService(HostProcess.Platform, input.platform),
    Effect.provideService(HostProcess.UserId, input.uid ?? 1000),
    Effect.map((error) => ({ error, commands })),
  );
};

type Host = {
  readonly label: string;
  /** What differs from the account's own cache. `undefined` is a path `lstat` cannot read. */
  readonly entries?: Readonly<Record<string, Entry | undefined>>;
  /** What sudo recorded of who ran it. What is left out, sudo did not record. */
  readonly sudo?: { readonly SUDO_UID?: string; readonly SUDO_GID?: string };
  readonly executable?: string;
  /** A directory whose listing fails. */
  readonly unlisted?: string;
  readonly id?: string;
  readonly version?: { readonly text: string; readonly exit: number };
  /** What differs from the local lists, by file. `undefined` is a file root cannot read. */
  readonly lists?: Readonly<Record<string, string | undefined>>;
  /** A directory that holds accounts as files. */
  readonly userdb?: ReadonlyArray<string>;
  /** What `getfacl` prints for a path where its access list differs from the mode. */
  readonly acl?: Readonly<Record<string, string>>;
  /** A path whose access list root cannot read. */
  readonly unreadableAcl?: string;
};

/** Root on the host the input states. `visited` is each path root read, in order. */
const rootProbing = (input: Omit<Host, "label">) => {
  const executable = input.executable ?? EXECUTABLE;
  const entries = { ...ACCOUNTS_CACHE, ...input.entries };
  const { spawner, commands } = hostReporting({
    ldd: LDD_IN_BARE_DEBIAN,
    version: input.version?.text ?? LOADER_ERROR,
    versionExit: input.version?.exit ?? 127,
    ...(input.id === undefined ? {} : { id: input.id }),
    getfacl: (path) =>
      input.unreadableAcl === path
        ? { text: "", exit: 1 }
        : { text: input.acl?.[path] ?? baseList(path, entries[path]), exit: 0 },
  });
  const recorded = input.sudo ?? { SUDO_UID: "1000", SUDO_GID: "1000" };
  const files: Readonly<Record<string, string | undefined>> = { ...LOCAL_LISTS, ...input.lists };
  const visited: Array<string> = [];
  // A path or file that cannot be read.
  const missing = (method: string, path: string) =>
    PlatformError.systemError({
      _tag: "NotFound",
      module: "FileSystem",
      method,
      pathOrDescriptor: path,
    });
  const fileSystem = FileSystem.makeNoop({
    lstat: (path) => {
      visited.push(path);
      const entry = entries[path];
      if (entry === undefined) return Effect.fail(missing("lstat", path));
      // Linux states the type in the first bits of the mode.
      const kind = entry.type ?? "Directory";
      const bits = kind === "File" ? 0o100000 : kind === "SymbolicLink" ? 0o120000 : 0o40000;
      return Effect.succeed({
        type: kind,
        mode: bits | (entry.mode ?? 0o755),
        uid: Option.some(entry.uid ?? 0),
        gid: Option.some(entry.gid ?? 0),
      } as FileSystem.File.Info);
    },
    readDirectory: (path) => {
      if (path === input.unlisted) return Effect.fail(missing("readdir", path));
      // A directory lists each path of the cache directly below it, read or not.
      const under = path === "/" ? "/" : `${path}/`;
      const names = Object.keys(entries)
        .filter(
          (other) =>
            other !== path && other.startsWith(under) && !other.slice(under.length).includes("/"),
        )
        .map((other) => other.slice(under.length));
      return names.length === 0 ? Effect.fail(missing("readdir", path)) : Effect.succeed(names);
    },
    // The host's files, where the input states them.
    exists: (path) => Effect.succeed((input.userdb ?? []).includes(path)),
    readFileString: (path) => {
      const text = files[path];
      return text === undefined ? Effect.fail(missing("readFile", path)) : Effect.succeed(text);
    },
  });
  const run = <A, E>(
    effect: Effect.Effect<A, E, ChildProcessSpawner.ChildProcessSpawner | FileSystem.FileSystem>,
  ) =>
    effect.pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner),
          Layer.succeed(FileSystem.FileSystem, fileSystem),
        ),
      ),
      Effect.provideService(HostProcess.UserId, 0),
      Effect.provideService(HostProcess.Environment, { ...recorded }),
      Effect.map((value) => ({ value, commands })),
    );
  return {
    commands,
    visited,
    missingLibraries: () => run(PreviewBrowserHost.missingLibraries(executable)),
    diagnoseLaunchFailure: () =>
      run(
        PreviewBrowserHost.diagnoseLaunchFailure({
          executable,
          output: LOADER_ERROR,
          setupCommand: "sudo t3 browser setup",
        }),
      ),
  };
};

describe("diagnoseLaunchFailure", () => {
  it.effect("keeps host setup guidance for a nonroot sandbox failure", () =>
    Effect.gen(function* () {
      const { error } = yield* diagnose({
        platform: "linux",
        output: PreviewBrowserHost.NO_SANDBOX_SIGNATURE,
        ldd: "",
      });
      expect(error).toBeInstanceOf(PreviewBrowserHost.PreviewBrowserSandboxError);
      expect(error?.message).toContain("Run `sudo t3 browser setup` on the host");
    }),
  );

  it.effect("names every library the loader cannot find", () =>
    Effect.gen(function* () {
      const { error, commands } = yield* diagnose({
        platform: "linux",
        output: "error while loading shared libraries: libglib-2.0.so.0",
        ldd: LDD_IN_BARE_DEBIAN,
      });
      expect(error).toMatchObject({
        _tag: "PreviewBrowserLibrariesError",
        libraries: MISSING,
      });
      expect(error?.message).toContain("Run `sudo t3 browser setup` on the host");
      expect(commands).toEqual(PLAIN);
    }),
  );

  it.effect("asks for no library when the browser exits without a loader diagnostic", () =>
    Effect.gen(function* () {
      const { error, commands } = yield* diagnose({
        platform: "linux",
        output: LOADER_ERROR,
        ldd: LDD_IN_BARE_DEBIAN,
        version: `bash: ${EXECUTABLE}: Permission denied\n`,
        versionExit: 1,
      });
      expect(error).toBeUndefined();
      expect(commands).toEqual([`${EXECUTABLE} --version`]);
    }),
  );
});

/** The cache with each path below its root owned by `uid`. */
const cacheOwnedBy = (uid: number) =>
  Object.fromEntries(
    Object.entries(ACCOUNTS_CACHE)
      .filter(([path]) => path.startsWith(`${CACHE}/`))
      .map(([path, entry]) => [path, { ...entry, uid }]),
  );

/** Each path of the cache, from its root down. */
const CACHE_PATHS = Object.keys(ACCOUNTS_CACHE).filter(
  (path) => path === CACHE || path.startsWith(`${CACHE}/`),
);

/** The cache with each path writable by group `gid`. */
const groupWritten = (gid: number) =>
  Object.fromEntries(
    CACHE_PATHS.map((path) => [
      path,
      {
        ...ACCOUNTS_CACHE[path],
        gid,
        mode: (ACCOUNTS_CACHE[path]?.mode ?? 0o755) | 0o020,
      },
    ]),
  );

/** The cache's root, writable by a group the local lists state. */
const GROUP_WRITTEN = { [CACHE]: { mode: 0o775, gid: 1000 } };

/** What `getfacl -n` prints for the cache's root, with the entries of its access list stated. */
const listing = (...entries: ReadonlyArray<string>) =>
  [
    `# file: ${CACHE}`,
    "# owner: 0",
    "# group: 0",
    "user::rwx",
    ...entries,
    "other::r-x",
    "",
    "",
  ].join("\n");

/** What root asks before it goes on, where the cache's root names who may write it. */
const ASKING = [acl(CACHE)];

// Each row states a host where only root and the account sudo came from can change the browser,
// so root probes as that account.
const onlyTheirs: ReadonlyArray<
  Host & {
    readonly commands: ReadonlyArray<string>;
    /** Each path root asks an access list for before the probe, the browser once more last. */
    readonly asks?: ReadonlyArray<string>;
  }
> = [
  {
    label: "the account made the browser's cache",
    commands: DROPPED,
  },
  {
    label: "root installed the browser into the account's cache",
    entries: cacheOwnedBy(0),
    commands: DROPPED,
  },
  {
    label: "sudo came from a group that is not the account's own",
    sudo: { SUDO_UID: "1000", SUDO_GID: "1002" },
    id: "uid=1000(me) gid=1002(devs) groups=1002(devs)\n",
    commands: [
      `${dropped(1002)} id`,
      `${dropped(1002)} ${EXECUTABLE} --version`,
      `${dropped(1002)} ldd ${EXECUTABLE}`,
    ],
  },
  {
    label: "a group with the account alone in it can write each path of the cache",
    entries: groupWritten(1000),
    asks: [...CACHE_PATHS, EXECUTABLE],
    commands: DROPPED,
  },
  {
    label: "root's group can write each path of the cache",
    entries: groupWritten(0),
    asks: [...CACHE_PATHS, EXECUTABLE],
    commands: DROPPED,
  },
  {
    label: "a second record of a group with the account alone in it lists the account too",
    lists: { [GROUPS]: `${LOCAL_LISTS[GROUPS]}mates:x:1000:me\n` },
    entries: groupWritten(1000),
    asks: [...CACHE_PATHS, EXECUTABLE],
    commands: DROPPED,
  },
  {
    label: "root's access list on the cache lets the account write",
    entries: { ...cacheOwnedBy(0), [CACHE]: { gid: 0, mode: 0o775 } },
    acl: { [CACHE]: listing("user:1000:rwx", "group::r-x", "mask::rwx") },
    asks: [CACHE],
    commands: DROPPED,
  },
  {
    label: "root's access list on the cache lets root and the account write",
    entries: { ...cacheOwnedBy(0), [CACHE]: { gid: 0, mode: 0o775 } },
    acl: { [CACHE]: listing("user:0:rwx", "user:1000:rwx", "group::r-x", "mask::rwx") },
    asks: [CACHE],
    commands: DROPPED,
  },
  {
    label: "the cache's access list names another account without write",
    entries: GROUP_WRITTEN,
    acl: { [CACHE]: listing("user:1001:r-x", "group::r-x", "mask::rwx") },
    asks: [CACHE],
    commands: DROPPED,
  },
  {
    label: "the mask of the cache's access list takes back the group's write",
    entries: { [CACHE]: { gid: 1002, mode: 0o775 } },
    acl: { [CACHE]: listing("group::rwx", "mask::r-x") },
    asks: [CACHE],
    commands: DROPPED,
  },
  {
    label: "the cache's access list lets a group with the account alone in it write",
    entries: { [CACHE]: { gid: 1002, mode: 0o775 } },
    acl: { [CACHE]: listing("group::r-x", "group:1000:rwx", "mask::rwx") },
    asks: [CACHE],
    commands: DROPPED,
  },
  {
    label: "the cache's access list for what it will hold names another account",
    entries: GROUP_WRITTEN,
    acl: {
      [CACHE]: listing(
        "group::rwx",
        "default:user:1001:rwx",
        "default:group::rwx",
        "default:mask::rwx",
      ),
    },
    asks: [CACHE],
    commands: DROPPED,
  },
  {
    label: "the local lists come before what systemd adds",
    lists: { [NSSWITCH]: "passwd: files systemd\ngroup: files systemd\n" },
    entries: GROUP_WRITTEN,
    asks: [CACHE],
    commands: DROPPED,
  },
  {
    label: "the browser is directly under the root directory",
    executable: "/chrome-headless-shell",
    entries: { "/chrome-headless-shell": { type: "File" } },
    commands: [
      `${AS_ME} id`,
      `${AS_ME} /chrome-headless-shell --version`,
      `${AS_ME} ldd /chrome-headless-shell`,
    ],
  },
];

// Each row states a host where sudo names nobody to probe as, or where an account besides root and
// that one may change what the probe would run. Root runs what `commands` states and no program of
// the probe.
const notTheirs: ReadonlyArray<Host & { readonly commands?: ReadonlyArray<string> }> = [
  { label: "sudo recorded no account", sudo: {} },
  { label: "sudo came from root", sudo: { SUDO_UID: "0", SUDO_GID: "0" } },
  {
    label: "sudo recorded the account's user but not its group",
    sudo: { SUDO_UID: "1000" },
  },
  {
    label: "sudo's record is not a number",
    sudo: { SUDO_UID: "me", SUDO_GID: "me" },
  },
  { label: "sudo recorded root's group", sudo: { SUDO_UID: "1000", SUDO_GID: "0" } },
  { label: "the root directory is another account's", entries: { "/": { uid: 1001 } } },
  {
    label: "a directory on the way there is another account's",
    entries: { "/home": { uid: 1001 } },
  },
  {
    label: "a group with another member can write a directory on the way there",
    entries: { [CACHE]: { mode: 0o775, gid: 1002 } },
    commands: ASKING,
  },
  {
    label: "everyone can write a directory on the way there",
    entries: { "/home/me": { mode: 0o1777 } },
  },
  {
    label: "a directory on the way there cannot be read",
    entries: { [`${CACHE}/linux64`]: undefined },
  },
  {
    label: "a link is on the way there",
    entries: { [`${CACHE}/linux64`]: { type: "SymbolicLink" } },
  },
  {
    label: "a group with another member can write the browser's directory",
    entries: { [DIRECTORY]: { mode: 0o775, gid: 1002 } },
    commands: [acl(DIRECTORY)],
  },
  { label: "the browser's directory cannot be listed", unlisted: DIRECTORY },
  { label: "an entry beside the browser cannot be read", entries: { [LIBRARY]: undefined } },
  {
    label: "a group with another member can write a library beside the browser",
    entries: { [LIBRARY]: { mode: 0o775, gid: 1002 } },
    commands: [acl(LIBRARY)],
  },
  {
    label: "a library beside the browser is another account's",
    entries: { [LIBRARY]: { uid: 1001 } },
  },
  {
    label: "a library beside the browser is a link",
    entries: { [LIBRARY]: { type: "SymbolicLink", mode: 0o777 } },
  },
  {
    label: "a directory beside the browser is another account's",
    entries: { [`${DIRECTORY}/locales`]: { uid: 1001 } },
  },
  {
    label: "everyone can write a file below a directory beside the browser",
    entries: { [`${DIRECTORY}/locales/en-US.pak`]: { mode: 0o666 } },
  },
  {
    label: "the browser is a link",
    entries: { [EXECUTABLE]: { type: "SymbolicLink", mode: 0o777 } },
  },
  {
    label: "the browser raises its own privileges",
    entries: { [EXECUTABLE]: { type: "File", mode: 0o4755 } },
  },
  { label: "the browser is a directory", entries: { [EXECUTABLE]: {} } },
  {
    label: "the browser's path is relative",
    executable: "tools/chrome-headless-shell/linux64/154/chrome-headless-shell",
  },
  {
    label: "the cache's access list lets another account write",
    entries: GROUP_WRITTEN,
    acl: { [CACHE]: listing("user:1001:rwx", "group::rwx", "mask::rwx") },
    commands: ASKING,
  },
  {
    label: "the cache's access list lets a group with another member write",
    entries: GROUP_WRITTEN,
    acl: { [CACHE]: listing("group::rwx", "group:1002:rwx", "mask::rwx") },
    commands: ASKING,
  },
  {
    label: "the cache's access list names a group the local lists lack",
    entries: GROUP_WRITTEN,
    acl: { [CACHE]: listing("group::rwx", "group:1003:rwx", "mask::rwx") },
    commands: ASKING,
  },
  {
    label: "the cache's access list lets an account the local lists lack write",
    entries: GROUP_WRITTEN,
    acl: { [CACHE]: listing("user:1002:rwx", "group::rwx", "mask::rwx") },
    commands: ASKING,
  },
  {
    label: "the cache's access list cannot be read",
    entries: GROUP_WRITTEN,
    unreadableAcl: CACHE,
    commands: ASKING,
  },
  {
    label: "the cache's access list prints nothing",
    entries: GROUP_WRITTEN,
    acl: { [CACHE]: "" },
    commands: ASKING,
  },
  {
    label: "the cache's access list lacks a class of the mode",
    entries: GROUP_WRITTEN,
    acl: { [CACHE]: "user::rwx\ngroup::rwx\n" },
    commands: ASKING,
  },
  {
    label: "the cache's access list states an entry in a form this cannot read",
    entries: GROUP_WRITTEN,
    acl: { [CACHE]: listing("group::rwx", "group:1000:rwx", "u:1001:rwx", "mask::rwx") },
    commands: ASKING,
  },
  {
    label: "the cache's access list says what root cannot read here",
    entries: GROUP_WRITTEN,
    acl: { [CACHE]: "user:nobody:rwx\n" },
    commands: ASKING,
  },
  {
    label: "the account's group is another account's login group",
    entries: GROUP_WRITTEN,
    lists: { [PASSWD]: `${LOCAL_LISTS[PASSWD]}pat:x:1002:1000::/home/pat:/bin/sh\n` },
    commands: ASKING,
  },
  {
    label: "the account's group lists another account",
    entries: GROUP_WRITTEN,
    lists: { [GROUPS]: `${LOCAL_LISTS[GROUPS]}mates:x:1000:sam\n` },
    commands: ASKING,
  },
  {
    label: "the local lists lack the account's group",
    entries: GROUP_WRITTEN,
    lists: { [GROUPS]: "root:x:0:\nsam:x:1001:\ndevs:x:1002:me,sam\n" },
    commands: ASKING,
  },
  {
    label: "the account's group lists a name the account list lacks",
    entries: GROUP_WRITTEN,
    lists: { [GROUPS]: `${LOCAL_LISTS[GROUPS]}mates:x:1000:pat\n` },
    commands: ASKING,
  },
  {
    label: "two account records give the account's name different ids",
    entries: GROUP_WRITTEN,
    lists: { [PASSWD]: `${LOCAL_LISTS[PASSWD]}me:x:1005:1005::/home/me2:/bin/sh\n` },
    commands: ASKING,
  },
  {
    label: "the account list cannot be read",
    entries: GROUP_WRITTEN,
    lists: { [PASSWD]: undefined },
    commands: ASKING,
  },
  {
    label: "the group list cannot be read",
    entries: GROUP_WRITTEN,
    lists: { [GROUPS]: undefined },
    commands: ASKING,
  },
  {
    label: "the host also asks a directory server for accounts",
    entries: GROUP_WRITTEN,
    lists: { [NSSWITCH]: "passwd: files ldap\ngroup: files\n" },
    commands: ASKING,
  },
  {
    label: "a list names no local files",
    entries: GROUP_WRITTEN,
    lists: { [NSSWITCH]: "passwd: systemd\ngroup: files\n" },
    commands: ASKING,
  },
  {
    label: "a directory holds accounts as files",
    entries: GROUP_WRITTEN,
    userdb: ["/etc/userdb"],
    commands: ASKING,
  },
  {
    label: "the name service's configuration cannot be read",
    entries: GROUP_WRITTEN,
    lists: { [NSSWITCH]: undefined },
    commands: ASKING,
  },
];

// Each row states a probe that stops without an answer, at the commands it ran.
const unknown: ReadonlyArray<Host & { readonly commands: ReadonlyArray<string> }> = [
  {
    label: "setpriv kept root",
    id: "uid=0(root) gid=1000(me) groups=1000(me)\n",
    commands: [`${AS_ME} id`],
  },
  {
    label: "setpriv kept root's group",
    id: "uid=1000(me) gid=0(root) groups=0(root)\n",
    commands: [`${AS_ME} id`],
  },
  {
    label: "the dropped probe could not run the browser",
    version: { text: `setpriv: failed to execute '${EXECUTABLE}': Permission denied\n`, exit: 127 },
    commands: [`${AS_ME} id`, `${AS_ME} ${EXECUTABLE} --version`],
  },
];

describe("probes run by root", () => {
  it.effect.each(onlyTheirs)("run as the account sudo came from when $label", (row) =>
    Effect.gen(function* () {
      const host = rootProbing(row);
      expect((yield* host.missingLibraries()).value).toEqual(MISSING);
      expect((yield* host.diagnoseLaunchFailure()).value).toMatchObject({
        _tag: "PreviewBrowserLibrariesError",
        libraries: MISSING,
      });
      const expected = [...(row.asks ?? []).map(acl), ...row.commands];
      expect(host.commands).toEqual([...expected, ...expected]);
    }),
  );

  it.effect.each(notTheirs)("run no probe when $label", (row) =>
    Effect.gen(function* () {
      const host = rootProbing(row);
      expect((yield* host.missingLibraries()).value).toEqual(ALL);
      expect((yield* host.diagnoseLaunchFailure()).value).toBeUndefined();
      const commands = row.commands ?? [];
      expect(host.commands).toEqual([...commands, ...commands]);
    }),
  );

  it.effect.each(unknown)("leave the libraries unknown when $label", (row) =>
    Effect.gen(function* () {
      const host = rootProbing(row);
      expect((yield* host.missingLibraries()).value).toEqual(ALL);
      expect((yield* host.diagnoseLaunchFailure()).value).toBeUndefined();
      expect(host.commands).toEqual([...row.commands, ...row.commands]);
    }),
  );

  it.effect("asks for no library when the dropped browser starts", () =>
    Effect.gen(function* () {
      const host = rootProbing({ version: { text: "Chrome 154\n", exit: 0 } });
      expect((yield* host.missingLibraries()).value).toEqual([]);
      expect(host.commands).toEqual([`${AS_ME} id`, `${AS_ME} ${EXECUTABLE} --version`]);
    }),
  );

  it.effect("stop at the first directory on the way there that fails", () =>
    Effect.gen(function* () {
      const host = rootProbing({ entries: { "/home/me": { type: "SymbolicLink" } } });
      expect((yield* host.missingLibraries()).value).toEqual(ALL);
      // Nothing below the link is read.
      expect(host.visited).toEqual(["/", "/home", "/home/me"]);
      expect(host.commands).toEqual([]);
    }),
  );

  it.effect("stop at the first entry beside the browser that fails", () =>
    Effect.gen(function* () {
      const host = rootProbing({ entries: { [LIBRARY]: { uid: 1001 } } });
      expect((yield* host.missingLibraries()).value).toEqual(ALL);
      expect(host.visited).toEqual([
        "/",
        "/home",
        "/home/me",
        "/home/me/.t3",
        "/home/me/.t3/tools",
        CACHE,
        `${CACHE}/linux64`,
        DIRECTORY,
        EXECUTABLE,
        LIBRARY,
      ]);
      expect(host.commands).toEqual([]);
    }),
  );
});
