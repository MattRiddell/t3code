import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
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
import { browserCommand } from "./browser.ts";

const USERNS_RESTRICTION = "/proc/sys/kernel/apparmor_restrict_unprivileged_userns";
const BROWSER_ROOT = "/home/me/.t3/tools/chrome-headless-shell";
const BROWSER = `${BROWSER_ROOT}/linux64/154/chrome-headless-shell`;

const notFound = (method: string, path: string) =>
  PlatformError.systemError({
    _tag: "NotFound",
    module: "FileSystem",
    method,
    pathOrDescriptor: path,
  });

/**
 * A French-locale Ubuntu host with the browser installed and a system font: either the userns
 * restriction on, or the restriction off and the browser missing libasound.
 */
const runSetupAsRoot = (input: {
  readonly profile: string | undefined;
  readonly missingAudioLibrary?: boolean;
}) => {
  const environment = { SUDO_USER: "me", LC_ALL: "fr_FR.UTF-8" };
  const files = new Map([
    [USERNS_RESTRICTION, input.missingAudioLibrary ? "0\n" : "1\n"],
    [BROWSER, ""],
    ["/usr/bin/apt-get", ""],
    ["/etc/passwd", "root:x:0:0:root:/root:/bin/bash\nme:x:1000:1000::/home/me:/bin/bash\n"],
  ]);
  if (input.profile !== undefined) {
    files.set(PreviewBrowserHost.APPARMOR_PROFILE_PATH, input.profile);
  }
  const directories = new Map([
    [BROWSER_ROOT, ["linux64"]],
    [`${BROWSER_ROOT}/linux64`, ["154"]],
  ]);
  const commands: Array<string> = [];
  const info = (path: string) =>
    Effect.succeed({
      type: "Directory",
      mode: 0o755,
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
    writeFileString: (path, content) => Effect.sync(() => void files.set(path, content)),
    realPath: (path) => Effect.succeed(path),
    lstat: info,
    stat: info,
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
      if (program === BROWSER) {
        output = input.missingAudioLibrary
          ? "error while loading shared libraries: libasound.so.2: cannot open shared object file\n"
          : "Chrome 154\n";
      }
      if (name === "apt-cache" && args[1] === "libasound2") {
        const locale = options.env?.LC_ALL ?? environment.LC_ALL;
        output = locale === "C" ? "Candidate: 1.2.8-1\n" : "Candidat : 1.2.8-1\n";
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
    return {
      output: (yield* TestConsole.logLines).join("\n"),
      profile: files.get(PreviewBrowserHost.APPARMOR_PROFILE_PATH),
      loads: commands.filter((command) => command.startsWith("apparmor_parser")),
      audioPackages: commands
        .find((command) => command.startsWith("apt-get install "))
        ?.split(" ")
        .filter((arg) => arg.startsWith("libasound")),
    };
  }).pipe(
    Effect.provideService(HostProcess.Platform, "linux"),
    Effect.provideService(HostProcess.UserId, 0),
    Effect.provideService(HostProcess.Environment, environment),
    Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    Effect.provideService(FileSystem.FileSystem, fileSystem),
    Effect.provide(Layer.mergeAll(NodeServices.layer, Layer.fresh(TestConsole.layer))),
  );
};

const LOAD = `apparmor_parser -r ${PreviewBrowserHost.APPARMOR_PROFILE_PATH}`;

it.effect.each([
  {
    label: "writes and loads a missing profile",
    profile: undefined,
    written: PreviewBrowserHost.APPARMOR_PROFILE,
    said: "Wrote and loaded",
  },
])("t3 browser setup as root $label", (input) =>
  Effect.gen(function* () {
    const result = yield* runSetupAsRoot({ profile: input.profile });
    expect(result.loads).toEqual([LOAD]);
    expect(result.profile).toBe(input.written);
    expect(result.output).toContain(input.said);
    expect(result.output).toContain("This host is ready for T3's browser.");
  }),
);
