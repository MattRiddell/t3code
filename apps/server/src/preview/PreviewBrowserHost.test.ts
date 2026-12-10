import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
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

const EXECUTABLE = "/home/me/.t3/tools/chrome-headless-shell/linux64/154/chrome-headless-shell";
const AS_ME = "setpriv --reuid=1000 --regid=1000 --clear-groups --";
const MISSING = ["libglib-2.0.so.0", "libnss3.so", "libX11.so.6"];
const PLAIN = [`${EXECUTABLE} --version`, `ldd ${EXECUTABLE}`];
const DROPPED = [
  `${AS_ME} id -u`,
  `${AS_ME} ${EXECUTABLE} --version`,
  `${AS_ME} ldd ${EXECUTABLE}`,
];

type Owner = { readonly uid: number; readonly gid: number; readonly mode: number };
const ROOT: Owner = { uid: 0, gid: 0, mode: 0o755 };
const ME: Owner = { uid: 1000, gid: 1000, mode: 0o755 };
const OTHER: Owner = { uid: 1001, gid: 1001, mode: 0o755 };
const meBelowHome = (path: string): Owner => (path.startsWith("/home/me") ? ME : ROOT);
// T3 makes a cache's directories group-writable, and a private group holds only their owner.
const meThroughGroup = (path: string): Owner =>
  path.startsWith("/home/me/.t3") ? { ...ME, mode: 0o775 } : meBelowHome(path);
const PRIVATE_GROUP = {
  group: "root:x:0:\nme:x:1000:\n",
  passwd: "root:x:0:0:root:/root:/bin/bash\nme:x:1000:1000::/home/me:/bin/bash\n",
};

type Host = {
  readonly label: string;
  readonly owner: (path: string) => Owner;
  readonly accounts?: { readonly group: string; readonly passwd: string } | "unreadable";
  readonly id?: string;
  readonly commands: ReadonlyArray<string>;
};

const hostReporting = (output: {
  readonly version: string;
  readonly ldd: string;
  readonly id?: string;
}) => {
  const commands: Array<string> = [];
  const spawner = ChildProcessSpawner.make((command) =>
    Effect.sync(() => {
      const { command: name, args } = command as unknown as {
        readonly command: string;
        readonly args: ReadonlyArray<string>;
      };
      commands.push([name, ...args].join(" "));
      // A dropped probe reaches the program that follows `--`.
      const [program] = name === "setpriv" ? args.slice(args.indexOf("--") + 1) : [name, ...args];
      const text =
        program === "id"
          ? (output.id ?? "1000\n")
          : program === "ldd"
            ? output.ldd
            : output.version;
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(0)),
        exitStatus: Effect.succeed({ _tag: "Exited", code: ChildProcessSpawner.ExitCode(0) }),
        isRunning: Effect.succeed(false),
        kill: () => Effect.void,
        unref: Effect.succeed(Effect.void),
        stdin: Sink.drain,
        stdout: Stream.empty,
        stderr: Stream.empty,
        all: Stream.make(new TextEncoder().encode(text)),
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
  return { spawner, commands };
};

const diagnose = (input: {
  platform: NodeJS.Platform;
  output: string;
  ldd: string;
  version?: string;
  uid?: number;
}) => {
  const { spawner, commands } = hostReporting({
    ldd: input.ldd,
    version: input.version ?? LOADER_ERROR,
  });
  return PreviewBrowserHost.diagnoseLaunchFailure({
    executable: EXECUTABLE,
    output: input.output,
    setupCommand: "sudo t3 browser setup",
  }).pipe(
    Effect.provide(Layer.mergeAll(FileSystem.layerNoop({}), Path.layer)),
    Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    Effect.provideService(HostProcess.Platform, input.platform),
    Effect.provideService(HostProcess.UserId, input.uid ?? 1000),
    Effect.map((error) => ({ error, commands })),
  );
};

/** Root on a host whose cache owners and local account lists the input states. */
const rootProbing = (input: Omit<Host, "label" | "commands">) => {
  const { spawner, commands } = hostReporting({
    ldd: LDD_IN_BARE_DEBIAN,
    version: LOADER_ERROR,
    ...(input.id === undefined ? {} : { id: input.id }),
  });
  const accounts = input.accounts ?? { group: "", passwd: "" };
  const fileSystem = FileSystem.makeNoop({
    realPath: (path) => Effect.succeed(path),
    stat: (path) =>
      Effect.succeed({
        type: path === EXECUTABLE ? "File" : "Directory",
        mode: input.owner(path).mode,
        uid: Option.some(input.owner(path).uid),
        gid: Option.some(input.owner(path).gid),
      } as FileSystem.File.Info),
    readFileString: (path) =>
      accounts === "unreadable"
        ? Effect.fail(
            PlatformError.systemError({
              _tag: "PermissionDenied",
              module: "FileSystem",
              method: "readFileString",
              pathOrDescriptor: path,
            }),
          )
        : Effect.succeed(path === "/etc/group" ? accounts.group : accounts.passwd),
  });
  const run = <A, E>(
    effect: Effect.Effect<
      A,
      E,
      ChildProcessSpawner.ChildProcessSpawner | FileSystem.FileSystem | Path.Path
    >,
  ) =>
    effect.pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner),
          Layer.succeed(FileSystem.FileSystem, fileSystem),
          Path.layer,
        ),
      ),
      Effect.provideService(HostProcess.UserId, 0),
      Effect.map((value) => ({ value, commands })),
    );
  return {
    commands,
    missingLibraries: () => run(PreviewBrowserHost.missingLibraries(EXECUTABLE)),
    diagnoseLaunchFailure: () =>
      run(
        PreviewBrowserHost.diagnoseLaunchFailure({
          executable: EXECUTABLE,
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
});

const oneReplacer: ReadonlyArray<Host> = [
  { label: "only root can replace the browser", owner: () => ROOT, commands: PLAIN },
  { label: "the browser sits below its owner's home", owner: meBelowHome, commands: DROPPED },
  {
    label: "a private group can write into the browser's directories",
    owner: meThroughGroup,
    accounts: PRIVATE_GROUP,
    commands: DROPPED,
  },
  {
    label: "a sticky world-writable directory is on the way there",
    owner: (path) => (path === "/home" ? { ...ROOT, mode: 0o1777 } : ROOT),
    commands: PLAIN,
  },
];

const noSingleReplacer: ReadonlyArray<Host> = [
  {
    label: "a world-writable directory is on the way there",
    owner: (path) => (path === "/home/me/.t3" ? { ...ROOT, mode: 0o777 } : ROOT),
    commands: [],
  },
  {
    label: "two accounts own the way there",
    owner: (path) => (path.startsWith("/home/me/.t3/tools") ? OTHER : meBelowHome(path)),
    commands: [],
  },
  {
    label: "another account's primary group can write there",
    owner: meThroughGroup,
    accounts: {
      ...PRIVATE_GROUP,
      passwd: `${PRIVATE_GROUP.passwd}other:x:1001:1000::/home/other:/bin/sh\n`,
    },
    commands: [],
  },
  {
    label: "the group of another account can write there",
    owner: meThroughGroup,
    accounts: { ...PRIVATE_GROUP, group: "root:x:0:\nme:x:1000:other\n" },
    commands: [],
  },
  {
    label: "the local lists lack a group that can write there",
    owner: meThroughGroup,
    commands: [],
  },
  {
    label: "the local account lists cannot be read",
    owner: meThroughGroup,
    accounts: "unreadable",
    commands: [],
  },
  { label: "setpriv kept root", owner: meBelowHome, id: "0\n", commands: [`${AS_ME} id -u`] },
];

describe("probes run by root", () => {
  it.effect.each(oneReplacer)("run as the replacer when $label", (row) =>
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

  it.effect.each(noSingleReplacer)("do not touch the browser when $label", (row) =>
    Effect.gen(function* () {
      const host = rootProbing(row);
      expect((yield* host.missingLibraries()).value).toEqual(
        PreviewBrowserHost.DEBIAN_PACKAGES.map((names) => names[0]),
      );
      expect((yield* host.diagnoseLaunchFailure()).value).toBeUndefined();
      expect(host.commands).toEqual([...row.commands, ...row.commands]);
    }),
  );
});
