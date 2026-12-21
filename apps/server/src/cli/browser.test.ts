import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import type { ThreadId } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NetService from "@t3tools/shared/Net";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PlatformError from "effect/PlatformError";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as TestConsole from "effect/testing/TestConsole";
import { Command } from "effect/cli";
import { ChildProcessSpawner } from "effect/process";

import packageJson from "../../package.json" with { type: "json" };
import * as PreviewBrowserHost from "../preview/PreviewBrowserHost.ts";
import { browserCommand, openBrowserUrl } from "./browser.ts";

const USERNS_RESTRICTION = "/proc/sys/kernel/apparmor_restrict_unprivileged_userns";
const BROWSER_ROOT = "/home/me/.t3/tools/chrome-headless-shell";
const BROWSER = `${BROWSER_ROOT}/linux64/154/chrome-headless-shell`;
const AS_ME = "/usr/bin/setpriv --reuid=1000 --regid=1000 --clear-groups --no-new-privs --";
const LOAD = `apparmor_parser -r ${PreviewBrowserHost.APPARMOR_PROFILE_PATH}`;

const notFound = (method: string, path: string) =>
  PlatformError.systemError({
    _tag: "NotFound",
    module: "FileSystem",
    method,
    pathOrDescriptor: path,
  });

/**
 * A French-locale Ubuntu host with the browser in the invoking account's cache and a system font:
 * either the userns restriction on, or the restriction off and the browser missing libasound. The
 * cache's group may write it where stated.
 */
const runSetupAsRoot = (input: {
  readonly profile: string | undefined;
  readonly missingAudioLibrary?: boolean;
  readonly sudoAccount?: boolean;
  readonly cacheMode?: number;
}) => {
  const environment = {
    SUDO_USER: "me",
    LC_ALL: "fr_FR.UTF-8",
    ...(input.sudoAccount === false ? {} : { SUDO_UID: "1000", SUDO_GID: "1000" }),
  };
  const files = new Map<string, string>([
    [USERNS_RESTRICTION, input.missingAudioLibrary ? "0\n" : "1\n"],
    [BROWSER, ""],
    ["/usr/bin/apt-get", ""],
  ]);
  if (input.profile !== undefined) {
    files.set(PreviewBrowserHost.APPARMOR_PROFILE_PATH, input.profile);
  }
  const directories = new Map([
    [BROWSER_ROOT, ["linux64"]],
    [`${BROWSER_ROOT}/linux64`, ["154"]],
    [`${BROWSER_ROOT}/linux64/154`, ["chrome-headless-shell"]],
  ]);
  const commands: Array<string> = [];
  // Only the cache carries the mode the input states; the way to it is root's alone.
  const mode = (path: string) =>
    path.startsWith(BROWSER_ROOT) ? (input.cacheMode ?? 0o755) : 0o755;
  const info = (path: string) =>
    Effect.succeed({
      type: path === BROWSER ? "File" : "Directory",
      mode: mode(path),
      uid: Option.some(path.startsWith("/home/me") ? 1000 : 0),
      gid: Option.some(path.startsWith("/home/me") ? 1000 : 0),
    } as FileSystem.File.Info);
  const fileSystem = FileSystem.makeNoop({
    exists: (path) => Effect.succeed(files.has(path)),
    readFileString: (path) => {
      const content = files.get(path);
      return content === undefined
        ? Effect.fail(notFound("readFileString", path))
        : Effect.succeed(content);
    },
    readDirectory: (path) => {
      const entries = directories.get(path);
      return entries === undefined
        ? Effect.fail(notFound("readDirectory", path))
        : Effect.succeed(entries);
    },
    readDirectoryEntries: (path) => {
      const entries = directories.get(path);
      return entries === undefined
        ? Effect.fail(notFound("readDirectoryEntries", path))
        : Effect.succeed(entries.map((name) => ({ name, type: "Directory" as const })));
    },
    writeFileString: (path, content) => Effect.sync(() => void files.set(path, content)),
    realPath: (path) => Effect.succeed(path),
    lstat: info,
  });
  const spawner = ChildProcessSpawner.make((command) =>
    Effect.sync(() => {
      if (command._tag !== "StandardCommand") throw new Error("Expected a standard command");
      const { command: name, args, options } = command;
      commands.push([name, ...args].join(" "));
      // Root's probe of the browser arrives through setpriv.
      const program = name === "/usr/bin/setpriv" ? args[args.indexOf("--") + 1] : name;
      let output = "";
      if (program === "id") output = "uid=1000(me) gid=1000(me) groups=1000(me)\n";
      if (name === "fc-match") output = "/usr/share/fonts/sans.ttf";
      // Root's own check of a path reads the classes of its mode.
      if (name === "/usr/bin/getfacl") {
        const asked = String(args.at(-1) ?? "");
        output =
          (mode(asked) & 0o020) !== 0
            ? "user::rwx\ngroup::rwx\nother::r-x\n"
            : "user::rwx\ngroup::r-x\nother::r-x\n";
      }
      if (program === BROWSER) {
        output = input.missingAudioLibrary
          ? "error while loading shared libraries: libasound.so.2: cannot open shared object file\n"
          : "Chrome 154\n";
      }
      if (name === "apt-cache") {
        const locale = options.env?.LC_ALL ?? environment.LC_ALL;
        const field = locale === "C" ? "Candidate:" : "Candidat :";
        output = args
          .slice(1)
          .map((pkg) => `${pkg}:\n  ${field} ${pkg === "libasound2" ? "1.2.8-1" : "(none)"}\n`)
          .join("");
      }
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(0)),
        exitStatus: Effect.succeed({ _tag: "Exited", code: ChildProcessSpawner.ExitCode(0) }),
        isRunning: Effect.succeed(false),
        kill: () => Effect.void,
        unref: Effect.succeed(Effect.void),
        stdin: Sink.drain,
        stdout: Stream.make(new TextEncoder().encode(output)),
        stderr: Stream.empty,
        all: Stream.make(new TextEncoder().encode(output)),
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
  return Effect.gen(function* () {
    yield* Command.runWith(browserCommand, { version: packageJson.version })([
      "setup",
      "--base-dir",
      "/home/me/.t3",
    ]);
    const install = commands.find((command) => command.startsWith("apt-get install "))?.split(" ");
    return {
      output: (yield* TestConsole.logLines).join("\n"),
      profile: files.get(PreviewBrowserHost.APPARMOR_PROFILE_PATH),
      loads: commands.filter((command) => command.startsWith("apparmor_parser")),
      probes: commands.filter((command) => command.startsWith("/usr/bin/setpriv")),
      // Root names a path to read its access list, which does not run the browser.
      browserRuns: commands.filter(
        (command) => command.includes(BROWSER) && !command.startsWith("/usr/bin/getfacl"),
      ),
      installed: install?.slice(4) ?? [],
      audioPackages: install?.filter((arg) => arg.startsWith("libasound")) ?? [],
      aptCacheCalls: commands.filter((command) => command.startsWith("apt-cache ")),
    };
  }).pipe(
    Effect.provideService(HostProcess.Platform, "linux"),
    Effect.provideService(HostProcess.UserId, 0),
    Effect.provideService(HostProcess.Environment, environment),
    Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    Effect.provideService(FileSystem.FileSystem, fileSystem),
    Effect.provide(
      Layer.mergeAll(
        NodeServices.layer,
        NodeCrypto.layer,
        NetService.layer,
        FetchHttpClient.layer,
        Layer.fresh(TestConsole.layer),
      ),
    ),
  );
};

it.effect.each([
  {
    label: "writes and loads a missing profile",
    profile: undefined,
    written: PreviewBrowserHost.APPARMOR_PROFILE,
    said: "Wrote and loaded",
    loads: [LOAD],
    probes: [`${AS_ME} id`, `${AS_ME} ${BROWSER} --version`],
    installed: 0,
    audioPackages: [],
  },
  {
    label: "probes the browser as the account sudo came from",
    profile: "profile on disk",
    missingAudioLibrary: true,
    written: "profile on disk",
    said: "Installed the browser's libraries.",
    loads: [],
    probes: [`${AS_ME} id`, `${AS_ME} ${BROWSER} --version`, `${AS_ME} ldd ${BROWSER}`],
    installed: PreviewBrowserHost.DEBIAN_PACKAGES.length,
    audioPackages: ["libasound2"],
  },
  {
    label: "installs every library without running the browser when sudo recorded no account",
    profile: "profile on disk",
    missingAudioLibrary: true,
    sudoAccount: false,
    written: "profile on disk",
    said: "Installed the browser's libraries.",
    loads: [],
    probes: [],
    installed: PreviewBrowserHost.DEBIAN_PACKAGES.length,
    audioPackages: ["libasound2"],
  },
  {
    label:
      "installs every library without running the browser when the account's group can write the cache",
    profile: "profile on disk",
    missingAudioLibrary: true,
    cacheMode: 0o775,
    written: "profile on disk",
    said: "Installed the browser's libraries.",
    loads: [],
    probes: [],
    installed: PreviewBrowserHost.DEBIAN_PACKAGES.length,
    audioPackages: ["libasound2"],
  },
])("t3 browser setup as root $label", (input) =>
  Effect.gen(function* () {
    const result = yield* runSetupAsRoot(input);
    expect(result.loads).toEqual(input.loads);
    expect(result.profile).toBe(input.written);
    expect(result.probes).toEqual(input.probes);
    expect(result.browserRuns).toEqual(input.probes.filter((command) => command.includes(BROWSER)));
    expect(result.installed).toHaveLength(input.installed);
    expect(result.installed.filter((name) => name === "libasound2")).toEqual(input.audioPackages);
    expect(result.output).toContain(input.said);
    expect(result.output).toContain("This host is ready for T3's browser.");
  }),
);

it.effect("t3 browser setup asks apt once, only about libraries with a t64 alternative", () =>
  Effect.gen(function* () {
    const result = yield* runSetupAsRoot({
      profile: PreviewBrowserHost.APPARMOR_PROFILE,
      missingAudioLibrary: true,
    });
    expect(result.aptCacheCalls).toEqual([
      `apt-cache policy ${PreviewBrowserHost.DEBIAN_PACKAGES.filter((names) => names.length > 1)
        .flat()
        .join(" ")}`,
    ]);
    expect(result.audioPackages).toEqual(["libasound2"]);
  }),
);

const OAUTH_URL = "https://github.com/login/device?code=AB&next=/";
const inThread = (url: string) =>
  `Opened in T3 Code's browser. If the page does not load, use this URL: ${url}`;
const onHost = (url: string) =>
  `Opened in this host's default browser. If no page opens, use this URL: ${url}`;
const nowhere = (url: string) => `No browser could open the page. Use this URL: ${url}`;

it.effect.each([
  {
    label: "opens a web page in the terminal's thread",
    env: { T3CODE_THREAD_ID: "thread-1", BROWSER: "/t3/bin/t3-browser" },
    url: OAUTH_URL,
    thread: "app" as const,
    hostFails: false,
    expected: { thread: [OAUTH_URL], host: [], printed: [inThread(OAUTH_URL)] },
  },
  {
    label: "opens on this host when the server says links open there",
    env: { T3CODE_THREAD_ID: "thread-1", BROWSER: "/t3/bin/t3-browser" },
    url: OAUTH_URL,
    thread: "system" as const,
    hostFails: false,
    expected: { thread: [OAUTH_URL], host: [OAUTH_URL], printed: [onHost(OAUTH_URL)] },
  },
  {
    label: "opens on this host when T3 cannot",
    env: { T3CODE_THREAD_ID: "thread-1", BROWSER: "/t3/bin/t3-browser", Browser: "x" },
    url: OAUTH_URL,
    thread: "fails" as const,
    hostFails: false,
    expected: { thread: [OAUTH_URL], host: [OAUTH_URL], printed: [onHost(OAUTH_URL)] },
  },
  {
    label: "opens on this host outside a thread's terminal",
    env: { BROWSER: "/t3/bin/t3-browser" },
    url: OAUTH_URL,
    thread: "app" as const,
    hostFails: false,
    expected: { thread: [], host: [OAUTH_URL], printed: [onHost(OAUTH_URL)] },
  },
  ...["file:///tmp/report.html", "javascript:alert(1)", "example.com"].map((url) => ({
    label: `leaves ${url} to this host`,
    env: { T3CODE_THREAD_ID: "thread-1" },
    url,
    thread: "app" as const,
    hostFails: false,
    expected: { thread: [], host: [url], printed: [onHost(url)] },
  })),
  {
    label: "prints the URL when no browser can open it",
    env: { T3CODE_THREAD_ID: "thread-1" },
    url: OAUTH_URL,
    thread: "fails" as const,
    hostFails: true,
    expected: { thread: [OAUTH_URL], host: [OAUTH_URL], printed: [nowhere(OAUTH_URL)] },
  },
])("t3 browser open $label", (input) =>
  Effect.gen(function* () {
    const thread: Array<string> = [];
    const host: Array<string> = [];
    yield* openBrowserUrl({
      url: input.url,
      openInThread: (threadId: ThreadId, url) =>
        Effect.gen(function* () {
          expect(threadId).toBe("thread-1");
          thread.push(url);
          if (input.thread === "fails") return yield* Effect.fail("unreachable");
          return input.thread;
        }),
      openOnHost: (url) =>
        Effect.gen(function* () {
          // The host opener must not hand the URL back to this command through $BROWSER.
          const env = yield* HostProcess.Environment;
          expect(Object.keys(env).filter((key) => key.toUpperCase() === "BROWSER")).toEqual([]);
          host.push(url);
          if (input.hostFails) return yield* Effect.fail("no opener");
        }),
    }).pipe(Effect.provideService(HostProcess.Environment, input.env));
    expect({ thread, host, printed: yield* TestConsole.errorLines }).toEqual(input.expected);
  }).pipe(Effect.provide(Layer.fresh(TestConsole.layer))),
);
