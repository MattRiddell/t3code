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
\tlibc.so.6 => /lib/x86_64-linux-gnu/libc.so.6 (0x00007f0c1b5c0000)
`;

// Chrome's own abort on Ubuntu 26.04 with unprivileged user namespaces restricted.

const LOADER_ERROR =
  "chrome-headless-shell: error while loading shared libraries: libglib-2.0.so.0: cannot open shared object file: No such file or directory";
const CACHE = "/home/me/.t3/tools/chrome-headless-shell";
const DIRECTORY = `${CACHE}/linux64/154`;
const EXECUTABLE = `${DIRECTORY}/chrome-headless-shell`;
const LIBRARY = `${DIRECTORY}/libvk_swiftshader.so`;
// A dropped probe gets one variable, and its programs come from where the system keeps them.
const PATH_ONLY = "PATH=/usr/sbin:/usr/bin:/sbin:/bin";
const dropped = (gid: number) =>
  `${PATH_ONLY} /usr/bin/setpriv --reuid=1000 --regid=${gid} --clear-groups --`;
const AS_ME = dropped(1000);
const ID_AS_ME = "uid=1000(me) gid=1000(me) groups=1000(me)\n";
const MISSING = ["libglib-2.0.so.0", "libnss3.so", "libX11.so.6"];
const PLAIN = [`${EXECUTABLE} --version`, `ldd ${EXECUTABLE}`];
const DROPPED = [`${AS_ME} id`, `${AS_ME} ${EXECUTABLE} --version`, `${AS_ME} ldd ${EXECUTABLE}`];
// What setup installs when it cannot tell which libraries are missing.
const ALL = PreviewBrowserHost.DEBIAN_PACKAGES.map((names) => names[0]);

/** One path as `lstat` shows it. What is left out is root's, a directory, and `755`. */
type Entry = {
  readonly type?: FileSystem.File.Type;
  readonly uid?: number;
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

/** A host where each program prints what the output states and exits as the browser would. */
const hostReporting = (output: {
  readonly version: string;
  readonly versionExit?: number;
  readonly ldd: string;
  readonly id?: string;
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
      const [program] =
        name === "/usr/bin/setpriv" ? args.slice(args.indexOf("--") + 1) : [name, ...args];
      const text =
        program === "id"
          ? (output.id ?? ID_AS_ME)
          : program === "ldd"
            ? output.ldd
            : output.version;
      // A loader error means the browser never started, which is exit 127.
      const exit = ChildProcessSpawner.ExitCode(
        output.versionExit ?? (text === LOADER_ERROR ? 127 : 0),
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
};

/** Root on the host the input states. */
const rootProbing = (input: Omit<Host, "label">) => {
  const executable = input.executable ?? EXECUTABLE;
  const { spawner, commands } = hostReporting({
    ldd: LDD_IN_BARE_DEBIAN,
    version: input.version?.text ?? LOADER_ERROR,
    versionExit: input.version?.exit ?? 127,
    ...(input.id === undefined ? {} : { id: input.id }),
  });
  const recorded = input.sudo ?? { SUDO_UID: "1000", SUDO_GID: "1000" };
  // A path that `lstat` or a listing cannot read.
  const missing = (method: string, path: string) =>
    PlatformError.systemError({
      _tag: "NotFound",
      module: "FileSystem",
      method,
      pathOrDescriptor: path,
    });
  const entries = { ...ACCOUNTS_CACHE, ...input.entries };
  const fileSystem = FileSystem.makeNoop({
    lstat: (path) => {
      const entry = entries[path];
      if (entry === undefined) return Effect.fail(missing("lstat", path));
      // Linux states the type in the first bits of the mode.
      const kind = entry.type ?? "Directory";
      const bits = kind === "File" ? 0o100000 : kind === "SymbolicLink" ? 0o120000 : 0o40000;
      return Effect.succeed({
        type: kind,
        mode: bits | (entry.mode ?? 0o755),
        uid: Option.some(entry.uid ?? 0),
        gid: Option.some(0),
      } as FileSystem.File.Info);
    },
    // A directory lists each path of the cache directly below it, read or not.
    readDirectory: (path) => {
      if (path === input.unlisted) return Effect.fail(missing("readdir", path));
      const names = Object.keys(ACCOUNTS_CACHE)
        .filter(
          (other) => other.startsWith(`${path}/`) && !other.slice(path.length + 1).includes("/"),
        )
        .map((other) => other.slice(path.length + 1));
      return names.length === 0 ? Effect.fail(missing("readdir", path)) : Effect.succeed(names);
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

// Each row states a host where only root and the account sudo came from can change the browser,
// so root probes as that account.
const onlyTheirs: ReadonlyArray<Host & { readonly commands: ReadonlyArray<string> }> = [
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
];

// Each row states a host where sudo names nobody to probe as, or where an account besides root and
// that one can change what the probe would run. Root touches no program.
const notTheirs: ReadonlyArray<Host> = [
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
  {
    label: "a directory on the way there is another account's",
    entries: { "/home": { uid: 1001 } },
  },
  {
    label: "the account's group can write a directory on the way there",
    entries: { [CACHE]: { mode: 0o775 } },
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
    label: "the account's group can write the browser's directory",
    entries: { [DIRECTORY]: { mode: 0o775 } },
  },
  { label: "the browser's directory cannot be listed", unlisted: DIRECTORY },
  { label: "an entry beside the browser cannot be read", entries: { [LIBRARY]: undefined } },
  {
    label: "the account's group can write a library beside the browser",
    entries: { [LIBRARY]: { mode: 0o775 } },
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
      expect(host.commands).toEqual([...row.commands, ...row.commands]);
    }),
  );

  it.effect.each(notTheirs)("touch no program when $label", (row) =>
    Effect.gen(function* () {
      const host = rootProbing(row);
      expect((yield* host.missingLibraries()).value).toEqual(ALL);
      expect((yield* host.diagnoseLaunchFailure()).value).toBeUndefined();
      expect(host.commands).toEqual([]);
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
});
