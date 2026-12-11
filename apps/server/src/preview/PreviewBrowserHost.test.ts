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
// A dropped probe gets one variable, and its programs come from where the system keeps them.
const PATH_ONLY = "PATH=/usr/sbin:/usr/bin:/sbin:/bin";
const AS_ME = `${PATH_ONLY} /usr/bin/setpriv --reuid=1000 --regid=1000 --clear-groups --`;
const ACL_CHECK = `${PATH_ONLY} /usr/bin/getfacl -n --skip-base --`;
const ID_AS_ME = "uid=1000(me) gid=1000(me) groups=1000(me)\n";
const MISSING = ["libglib-2.0.so.0", "libnss3.so", "libX11.so.6"];
const PLAIN = [`${EXECUTABLE} --version`, `ldd ${EXECUTABLE}`];
const DROPPED = [`${AS_ME} id`, `${AS_ME} ${EXECUTABLE} --version`, `${AS_ME} ldd ${EXECUTABLE}`];
// The access control lists come first, then the dropped probe.
const CHECKED = [ACL_CHECK, ...DROPPED];
// What eniac names as the sources of its accounts.
const LOCAL_SWITCH = "passwd: files systemd\ngroup: files systemd\n";
/** What `getfacl -n` prints for one path that has more than the base entries. */
const listing = (...entries: ReadonlyArray<string>) =>
  [
    "# file: /home/me/.t3",
    "# owner: 0",
    "# group: 0",
    "user::rwx",
    ...entries,
    "group::r-x",
    "other::r-x",
    "",
    "",
  ].join("\n");

type Owner = { readonly uid: number; readonly gid: number; readonly mode: number };
const ROOT: Owner = { uid: 0, gid: 0, mode: 0o755 };
const ME: Owner = { uid: 1000, gid: 1000, mode: 0o755 };
const OTHER: Owner = { uid: 1001, gid: 1001, mode: 0o755 };
const meBelowHome = (path: string): Owner => (path.startsWith("/home/me") ? ME : ROOT);
// T3 makes a cache's directories group-writable, and a private group holds only their owner.
const meThroughGroup = (path: string): Owner =>
  path.startsWith("/home/me/.t3") ? { ...ME, mode: 0o775 } : meBelowHome(path);
const groupBelowHome = (path: string): Owner =>
  path.startsWith("/home/me/.t3") ? { ...ROOT, gid: 1000, mode: 0o775 } : ROOT;
const PRIVATE_GROUP = {
  group: "root:x:0:\nme:x:1000:\n",
  passwd: "root:x:0:0:root:/root:/bin/bash\nme:x:1000:1000::/home/me:/bin/bash\n",
};

type Host = {
  readonly label: string;
  readonly owner: (path: string) => Owner;
  readonly executable?: string;
  readonly accounts?: { readonly group: string; readonly passwd: string } | "unreadable";
  readonly nsswitch?: string;
  readonly userdb?: true;
  /** Each link's target, as `readlink` prints it. */
  readonly links?: Readonly<Record<string, string>>;
  readonly id?: string;
  readonly version?: { readonly text: string; readonly exit: number };
  /** What the access control lists let write, or that their check is not installed. */
  readonly acl?: string | "missing";
  readonly aclExit?: number;
  readonly commands: ReadonlyArray<string>;
};

const hostReporting = (output: {
  readonly version: string;
  readonly versionExit?: number;
  readonly ldd: string;
  readonly id?: string;
  readonly acl?: string | "missing";
  readonly aclExit?: number;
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
      const lists = name === "/usr/bin/getfacl";
      if (lists && output.acl === "missing") {
        return Effect.fail(
          PlatformError.systemError({
            _tag: "NotFound",
            module: "ChildProcess",
            method: "spawn",
            pathOrDescriptor: name,
          }),
        );
      }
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
        lists ? (output.aclExit ?? 0) : (output.versionExit ?? (text === LOADER_ERROR ? 127 : 0)),
      );
      const printed = new TextEncoder().encode(lists ? (output.acl ?? "") : text);
      return Effect.succeed(
        ChildProcessSpawner.makeHandle({
          pid: ChildProcessSpawner.ProcessId(1),
          exitCode: Effect.succeed(exit),
          exitStatus: Effect.succeed({ _tag: "Exited", code: exit }),
          isRunning: Effect.succeed(false),
          kill: () => Effect.void,
          unref: Effect.succeed(Effect.void),
          stdin: Sink.drain,
          stdout: lists ? Stream.make(printed) : Stream.empty,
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
    Effect.provide(Layer.mergeAll(FileSystem.layerNoop({}), Path.layer)),
    Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    Effect.provideService(HostProcess.Platform, input.platform),
    Effect.provideService(HostProcess.UserId, input.uid ?? 1000),
    Effect.map((error) => ({ error, commands })),
  );
};

/** Root on a host whose cache owners, links and local account lists the input states. */
const rootProbing = (input: Omit<Host, "label" | "commands">) => {
  const executable = input.executable ?? EXECUTABLE;
  const { spawner, commands } = hostReporting({
    ldd: LDD_IN_BARE_DEBIAN,
    version: input.version?.text ?? LOADER_ERROR,
    versionExit: input.version?.exit ?? 127,
    ...(input.id === undefined ? {} : { id: input.id }),
    ...(input.acl === undefined ? {} : { acl: input.acl }),
    ...(input.aclExit === undefined ? {} : { aclExit: input.aclExit }),
  });
  const accounts = input.accounts ?? { group: "", passwd: "" };
  const links = input.links ?? {};
  // The kernel's walk: `..` names the directory reached, and a link's relative target starts
  // where the link sits. `undefined` is ELOOP.
  const walk = (path: string, followLast: boolean, hops = 0): string | undefined => {
    if (hops > 40) return undefined;
    let real = "";
    const steps = path.split("/").filter((step) => step !== "" && step !== ".");
    const last = steps.length - 1;
    for (const [index, step] of steps.entries()) {
      if (step === "..") real = real.slice(0, real.lastIndexOf("/"));
      else {
        const next = `${real}/${step}`;
        if (index === last && !followLast) return next;
        const target = links[next];
        if (target === undefined) real = next;
        else {
          const reached = walk(
            target.startsWith("/") ? target : `${real}/${target}`,
            true,
            hops + 1,
          );
          if (reached === undefined) return undefined;
          real = reached;
        }
      }
    }
    return real === "" ? "/" : real;
  };
  /** The link that `lstat` finds at `path`. */
  const linkAt = (path: string) => {
    const where = walk(path, false);
    return where === undefined ? undefined : links[where];
  };
  const info = (path: string, type: FileSystem.File.Type) =>
    Effect.succeed({
      type,
      mode: input.owner(path).mode,
      uid: Option.some(input.owner(path).uid),
      gid: Option.some(input.owner(path).gid),
    } as FileSystem.File.Info);
  const fileSystem = FileSystem.makeNoop({
    realPath: (path) => {
      const real = walk(path, true);
      return real === undefined
        ? Effect.fail(
            PlatformError.systemError({
              _tag: "Unknown",
              module: "FileSystem",
              method: "realpath",
              pathOrDescriptor: path,
            }),
          )
        : Effect.succeed(real);
    },
    lstat: (path) => info(path, linkAt(path) === undefined ? "Directory" : "SymbolicLink"),
    stat: (path) => info(path, path.endsWith("/chrome-headless-shell") ? "File" : "Directory"),
    readLink: (path) => {
      const target = linkAt(path);
      return target === undefined
        ? Effect.die(new Error(`not a link: ${path}`))
        : Effect.succeed(target);
    },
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

// Each row states a host where one account outside root can replace the browser, so root probes
// as that account.
const oneReplacer: ReadonlyArray<Host> = [
  {
    label: "the browser sits below its owner's home",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    commands: CHECKED,
  },
  {
    label: "the browser's group is not the group its owner logs in with",
    owner: (path) => (path === EXECUTABLE ? { ...ME, gid: 0 } : meBelowHome(path)),
    accounts: PRIVATE_GROUP,
    commands: CHECKED,
  },
  {
    label: "a link on the way there belongs to the browser's owner",
    owner: (path) => (path.startsWith("/srv/t3") ? ME : meBelowHome(path)),
    accounts: PRIVATE_GROUP,
    links: { [LINK]: SERVICE_LINK },
    commands: CHECKED,
  },
  {
    label: "a private group can write into the browser's directories",
    owner: meThroughGroup,
    accounts: PRIVATE_GROUP,
    commands: CHECKED,
  },
  {
    label: "a private group can write into root's directories",
    owner: groupBelowHome,
    accounts: PRIVATE_GROUP,
    commands: CHECKED,
  },
  {
    label: "a sticky world-writable directory is on the way there",
    owner: (path) => (path === "/home" ? { ...ROOT, mode: 0o1777 } : meBelowHome(path)),
    accounts: PRIVATE_GROUP,
    commands: CHECKED,
  },
  {
    label: "an access control list lets write the group that holds only the account",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    acl: listing("group:1000:rwx", "mask::rwx"),
    commands: CHECKED,
  },
  {
    label: "an access control list names only accounts that can already write there",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    acl: listing("user:0:rwx", "user:1000:rwx"),
    commands: CHECKED,
  },
  {
    label: "an access control list entry is limited by its mask",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    acl: listing("user:1001:rwx", "mask::r-x"),
    commands: CHECKED,
  },
  {
    label: "a directory's default entries apply only to what is made there later",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    acl: listing("default:user:1001:rwx", "default:mask::rwx"),
    commands: CHECKED,
  },
];

// Each row states a host where root, no account, or more than one account can replace the
// browser, so root runs none of it.
const noSingleReplacer: ReadonlyArray<Host> = [
  { label: "only root can replace the browser", owner: () => ROOT, commands: [] },
  {
    label: "only root can replace the browser past a sticky world-writable directory",
    owner: (path) => (path === "/home" ? { ...ROOT, mode: 0o1777 } : ROOT),
    commands: [],
  },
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
    // The kernel steps back from /srv, where the way reached, not from /opt, where it started.
    label: "a link's relative target steps back from the directory that holds it",
    executable: "/opt/cache/browser/154/chrome-headless-shell",
    owner: (path) => (path === "/srv/browser" ? { ...ROOT, mode: 0o777 } : ROOT),
    links: {
      "/opt/cache": "/srv/cache",
      "/srv/cache/browser": "../browser/current",
      "/srv/browser/current": "/releases/159",
    },
    commands: [],
  },
  {
    label: "an access control list lets another account write there",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    acl: listing("user:1001:rwx", "mask::rwx"),
    commands: [ACL_CHECK],
  },
  {
    label: "an access control list lets a group write that holds another account",
    owner: meBelowHome,
    accounts: {
      group: "root:x:0:\nme:x:1000:\nstaff:x:1010:other\n",
      passwd: `${PRIVATE_GROUP.passwd}other:x:1001:1001::/home/other:/bin/sh\n`,
    },
    acl: listing("group:1010:rwx", "mask::rwx"),
    commands: [ACL_CHECK],
  },
  {
    label: "the local lists lack a group that an access control list lets write there",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    acl: listing("group:1001:rwx", "mask::rwx"),
    commands: [ACL_CHECK],
  },
  {
    label: "a directory server also names a group that an access control list lets write there",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    nsswitch: "passwd: files ldap\ngroup: files ldap\n",
    acl: listing("group:1000:rwx", "mask::rwx"),
    commands: [ACL_CHECK],
  },
  {
    label: "the access control list check cannot run",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    acl: "missing",
    commands: [ACL_CHECK],
  },
  {
    label: "the access control list check fails",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    aclExit: 1,
    commands: [ACL_CHECK],
  },
  {
    label: "the access control list check prints what is not an entry",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    acl: "user:nobody:rwx\n",
    commands: [ACL_CHECK],
  },
  {
    label: "setpriv kept root",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    id: "uid=0(root) gid=0(root) groups=0(root)\n",
    commands: [ACL_CHECK, `${AS_ME} id`],
  },
  {
    label: "setpriv kept root's group",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    id: "uid=1000(me) gid=0(root) groups=0(root)\n",
    commands: [ACL_CHECK, `${AS_ME} id`],
  },
  {
    label: "the dropped probe could not run the browser",
    owner: meBelowHome,
    accounts: PRIVATE_GROUP,
    version: { text: `setpriv: failed to execute '${EXECUTABLE}': Permission denied\n`, exit: 127 },
    commands: [ACL_CHECK, `${AS_ME} id`, `${AS_ME} ${EXECUTABLE} --version`],
  },
];

/** The commands that ran, with the paths each access control list check names left out. */
const stated = (commands: ReadonlyArray<string>) =>
  commands.map((command) => (command.startsWith(ACL_CHECK) ? ACL_CHECK : command));

describe("probes run by root", () => {
  it.effect("asks the access control lists of the way there, minus the sticky directories", () =>
    Effect.gen(function* () {
      const host = rootProbing({
        owner: (path) => (path === "/home" ? { ...ROOT, mode: 0o1777 } : meBelowHome(path)),
        accounts: PRIVATE_GROUP,
      });
      yield* host.missingLibraries();
      const checked = host.commands[0]!.slice(ACL_CHECK.length).split(" ");
      expect(checked).toEqual(
        expect.arrayContaining([EXECUTABLE, "/home/me/.t3", "/home/me", "/"]),
      );
      expect(checked).not.toContain("/home");
    }),
  );

  it.effect.each(oneReplacer)("run as the replacer when $label", (row) =>
    Effect.gen(function* () {
      const host = rootProbing(row);
      expect((yield* host.missingLibraries()).value).toEqual(MISSING);
      expect((yield* host.diagnoseLaunchFailure()).value).toMatchObject({
        _tag: "PreviewBrowserLibrariesError",
        libraries: MISSING,
      });
      expect(stated(host.commands)).toEqual([...row.commands, ...row.commands]);
    }),
  );

  it.effect.each(noSingleReplacer)("do not touch the browser when $label", (row) =>
    Effect.gen(function* () {
      const host = rootProbing(row);
      expect((yield* host.missingLibraries()).value).toEqual(
        PreviewBrowserHost.DEBIAN_PACKAGES.map((names) => names[0]),
      );
      expect((yield* host.diagnoseLaunchFailure()).value).toBeUndefined();
      expect(stated(host.commands)).toEqual([...row.commands, ...row.commands]);
    }),
  );
});
