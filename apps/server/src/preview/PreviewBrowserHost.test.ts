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

const CACHE = "/home/me/.t3/tools/chrome-headless-shell";
const LINK = `${CACHE}/linux64`;
const SERVICE_LINK = "/srv/t3/browser";
const EXECUTABLE = `${LINK}/154/chrome-headless-shell`;
const AS_ME = "setpriv --reuid=1000 --regid=1000 --clear-groups --";
const ID_AS_ME = "uid=1000(me) gid=1000(me) groups=1000(me)\n";
const MISSING = ["libglib-2.0.so.0", "libnss3.so", "libX11.so.6"];
const PLAIN = [`${EXECUTABLE} --version`, `ldd ${EXECUTABLE}`];
const DROPPED = [`${AS_ME} id`, `${AS_ME} ${EXECUTABLE} --version`, `${AS_ME} ldd ${EXECUTABLE}`];
// What eniac names as the sources of its accounts.
const LOCAL_SWITCH = "passwd: files systemd\ngroup: files systemd\n";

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
  readonly nsswitch?: string;
  readonly userdb?: true;
  /** Each link's target, as `readlink` prints it. */
  readonly links?: Readonly<Record<string, string>>;
  readonly id?: string;
  readonly version?: { readonly text: string; readonly exit: number };
  readonly commands: ReadonlyArray<string>;
};

const hostReporting = (output: {
  readonly version: string;
  readonly versionExit?: number;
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
          ? (output.id ?? ID_AS_ME)
          : program === "ldd"
            ? output.ldd
            : output.version;
      // A loader error means the browser never started, which is exit 127.
      const exit = ChildProcessSpawner.ExitCode(
        output.versionExit ?? (text === LOADER_ERROR ? 127 : 0),
      );
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode: Effect.succeed(exit),
        exitStatus: Effect.succeed({ _tag: "Exited", code: exit }),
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
    Effect.provide(Layer.mergeAll(FileSystem.layerNoop({}), Path.layer)),
    Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    Effect.provideService(HostProcess.Platform, input.platform),
    Effect.provideService(HostProcess.UserId, input.uid ?? 1000),
    Effect.map((error) => ({ error, commands })),
  );
};

/** Root on a host whose cache owners, links and local account lists the input states. */
const rootProbing = (input: Omit<Host, "label" | "commands">) => {
  const { spawner, commands } = hostReporting({
    ldd: LDD_IN_BARE_DEBIAN,
    version: input.version?.text ?? LOADER_ERROR,
    versionExit: input.version?.exit ?? 127,
    ...(input.id === undefined ? {} : { id: input.id }),
  });
  const accounts = input.accounts ?? { group: "", passwd: "" };
  const links = input.links ?? {};
  // A link that names a directory moves everything below it.
  const target = (path: string) => {
    let real = path;
    for (let hops = 0; hops < 8; hops++) {
      const link = Object.keys(links).find((key) => real === key || real.startsWith(`${key}/`));
      if (link === undefined) return real;
      real = links[link]! + real.slice(link.length);
    }
    return real;
  };
  const info = (path: string, type: FileSystem.File.Type) =>
    Effect.succeed({
      type,
      mode: input.owner(path).mode,
      uid: Option.some(input.owner(path).uid),
      gid: Option.some(input.owner(path).gid),
    } as FileSystem.File.Info);
  const fileSystem = FileSystem.makeNoop({
    realPath: (path) => Effect.succeed(target(path)),
    lstat: (path) => info(path, links[path] === undefined ? "Directory" : "SymbolicLink"),
    stat: (path) => info(path, path.endsWith("/chrome-headless-shell") ? "File" : "Directory"),
    readLink: (path) =>
      links[path] === undefined
        ? Effect.die(new Error(`not a link: ${path}`))
        : Effect.succeed(links[path]),
    exists: () => Effect.succeed(input.userdb === true),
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
        : Effect.succeed(
            path === "/etc/group"
              ? accounts.group
              : path === "/etc/nsswitch.conf"
                ? (input.nsswitch ?? LOCAL_SWITCH)
                : accounts.passwd,
          ),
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

const oneReplacer: ReadonlyArray<Host> = [
  { label: "only root can replace the browser", owner: () => ROOT, commands: PLAIN },
  {
    label: "the browser sits below its owner's home",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    commands: DROPPED,
  },
  {
    label: "the browser's group is not the group its owner logs in with",
    owner: (path) => (path === EXECUTABLE ? { ...ME, gid: 0 } : meBelowHome(path)),
    accounts: PRIVATE_GROUP,
    commands: DROPPED,
  },
  {
    label: "a link on the way there belongs to the browser's owner",
    owner: (path) => (path.startsWith("/srv/t3") ? ME : meBelowHome(path)),
    accounts: PRIVATE_GROUP,
    links: { [LINK]: SERVICE_LINK },
    commands: DROPPED,
  },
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
    label: "a link on the way there belongs to another account",
    owner: (path) => (path.startsWith("/srv/t3") ? OTHER : meBelowHome(path)),
    accounts: PRIVATE_GROUP,
    links: { [LINK]: SERVICE_LINK, [SERVICE_LINK]: "/opt/t3/chrome-headless-shell" },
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
    label: "the local lists lack the account",
    owner: meBelowHome,
    accounts: { group: PRIVATE_GROUP.group, passwd: "root:x:0:0:root:/root:/bin/bash\n" },
    commands: [],
  },
  {
    label: "the account's primary group is root's",
    owner: meBelowHome,
    accounts: {
      ...PRIVATE_GROUP,
      passwd: PRIVATE_GROUP.passwd.replace("me:x:1000:1000:", "me:x:1000:0:"),
    },
    commands: [],
  },
  {
    label: "the local lists cannot be read",
    owner: meThroughGroup,
    accounts: "unreadable",
    commands: [],
  },
  {
    label: "a directory server also names the accounts",
    owner: meThroughGroup,
    accounts: PRIVATE_GROUP,
    nsswitch: "passwd: files ldap\ngroup: files ldap\n",
    commands: [],
  },
  {
    label: "the group list comes only from systemd",
    owner: meThroughGroup,
    accounts: PRIVATE_GROUP,
    nsswitch: "passwd: files systemd\ngroup: systemd\n",
    commands: [],
  },
  {
    label: "systemd holds accounts dropped in as files",
    owner: meThroughGroup,
    accounts: PRIVATE_GROUP,
    userdb: true,
    commands: [],
  },
  {
    label: "setpriv kept root",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    id: "uid=0(root) gid=0(root) groups=0(root)\n",
    commands: [`${AS_ME} id`],
  },
  {
    label: "setpriv kept root's group",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    id: "uid=1000(me) gid=0(root) groups=0(root)\n",
    commands: [`${AS_ME} id`],
  },
  {
    label: "the dropped probe could not run the browser",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    version: { text: `setpriv: failed to execute '${EXECUTABLE}': Permission denied\n`, exit: 127 },
    commands: [`${AS_ME} id`, `${AS_ME} ${EXECUTABLE} --version`],
  },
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
