#!/usr/bin/env node
// Runs CI's unused-code check as one cached Knip pass: files and dependencies
// everywhere, unused exports in the workspaces that are kept clean of them.

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { Command, Flag } from "effect/cli";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { fromYaml } from "@t3tools/shared/schemaYaml";

const encodeJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

const EXPORT_WORKSPACES = [
  "apps/server",
  "apps/desktop",
  "apps/web",
  "packages/client-runtime",
  "packages/contracts",
  "packages/effect-acp",
  "packages/effect-codex-app-server",
  "packages/shared",
  "packages/ssh",
  "packages/tailscale",
  "packages/provider-core",
  "packages/provider-acp",
  "packages/provider-acp-registry",
  "packages/provider-testing",
  "packages/provider-pi",
  "packages/provider-muse",
  "packages/provider-opencode",
  "packages/provider-cursor",
  "packages/provider-fx",
  "packages/provider-kiro",
  "packages/secret-provider-core",
  "packages/secret-provider-definitions",
  "packages/secret-provider-onepassword",
  "packages/source-control-core",
  "packages/source-control-cursor-origin",
  "packages/source-control-definitions",
  "packages/source-control-azure-devops",
  "packages/source-control-bitbucket",
  "packages/source-control-forgejo",
  "packages/source-control-gitcafe",
  "packages/source-control-github",
  "packages/source-control-gitlab",
  "packages/source-control-tanstack-source",
  "packages/source-control-testing",
];

// Files that decide how an import resolves or what Knip reports, beyond the
// source file that holds the import.
const RESOLUTION_FILE =
  /(^|\/)(package\.json|tsconfig[^/]*\.json|knip\.jsonc?|\.gitignore|pnpm-lock\.yaml|pnpm-workspace\.yaml)$|^patches\//;

// Knip's cache and the schema verdicts each trust the contents of the files
// they read, so neither notices an unchanged import resolving elsewhere. Both
// are kept only while this is unchanged: the file list, manifests, tsconfigs,
// installed packages and these scripts. None (git failed) runs uncached.
const fingerprint = Effect.fn("knipCheck.fingerprint")(function* (
  cwd: string,
  scripts: ReadonlyArray<string>,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const digest = yield* Digest.Digest;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  // Untracked files count and ignored ones do not, as for Knip. A tracked file
  // deleted from disk is listed a second time by --deleted.
  const [files, exitCode] = yield* Effect.scoped(
    Effect.gen(function* () {
      const handle = yield* spawner.spawn(
        ChildProcess.make(
          "git",
          ["ls-files", "--cached", "--others", "--deleted", "--exclude-standard", "-z"],
          { cwd },
        ),
      );
      return yield* Effect.all(
        [Stream.mkString(Stream.decodeText(handle.stdout)), handle.exitCode],
        {
          concurrency: 2,
        },
      );
    }),
  ).pipe(Effect.orElseSucceed(() => ["", 1] as const));
  if (exitCode !== 0) return Option.none<string>();

  const contents = yield* Effect.forEach(
    [
      ...files
        .split("\0")
        .filter((file) => RESOLUTION_FILE.test(file))
        .map((file) => path.join(cwd, file)),
      path.join(cwd, "node_modules/.pnpm/lock.yaml"),
      ...scripts,
    ],
    (file) =>
      fs.readFile(file).pipe(
        Effect.flatMap((bytes) => digest.digestHex(Digest.sha256, bytes)),
        Effect.orElseSucceed(() => "missing"),
        Effect.map((hash) => `${file}\0${hash}`),
      ),
    { concurrency: 32 },
  );
  return Option.some(
    yield* digest.digestHex(
      Digest.sha256,
      new TextEncoder().encode(`${files}\n${contents.join("\n")}`),
    ),
  );
});

// Fork (#100488): with --staged (the pre-commit hook) outside CI, leave out workspaces
// whose dependencies are not installed. A staged file in one of them, or in a
// repo-wide knip input, refuses the check, so what a commit touches is checked.
const REPO_WIDE_INPUT =
  /^(package\.json|knip\.jsonc?|pnpm-workspace\.yaml|tsconfig[^/]*\.json|\.gitignore)$|^patches\/|^scripts\/knip-schemas\.ts$/;

const decodeWorkspaceConfig = Schema.decodeEffect(
  fromYaml(Schema.Struct({ packages: Schema.optional(Schema.Array(Schema.String)) })),
);
const decodeManifest = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      name: Schema.optional(Schema.String),
      dependencies: Schema.optional(Schema.Record(Schema.String, Schema.String)),
      devDependencies: Schema.optional(Schema.Record(Schema.String, Schema.String)),
    }),
  ),
);

// Workspace directories, relative to cwd, sorted.
const workspaceDirs = Effect.fn("knipCheck.workspaceDirs")(function* (cwd: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* decodeWorkspaceConfig(
    yield* fs.readFileString(path.join(cwd, "pnpm-workspace.yaml")),
  );
  const dirs = yield* Effect.forEach(config.packages ?? [], (pattern) =>
    pattern.endsWith("/*")
      ? fs
          .readDirectory(path.join(cwd, pattern.slice(0, -2)))
          .pipe(Effect.map((names) => names.map((name) => `${pattern.slice(0, -2)}/${name}`)))
      : Effect.succeed([pattern]),
  );
  return dirs.flat().toSorted();
});

// Workspace directories, relative to cwd, whose declared dependencies and
// devDependencies are not all installed. A dependency counts as installed when
// its package.json is in the workspace's node_modules or the root's.
export const uninstalledWorkspaces = Effect.fn("knipCheck.uninstalledWorkspaces")(function* (
  cwd: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const skipped: Array<string> = [];
  for (const dir of yield* workspaceDirs(cwd)) {
    const manifestPath = path.join(cwd, dir, "package.json");
    if (!(yield* fs.exists(manifestPath))) continue;
    const manifest = yield* decodeManifest(yield* fs.readFileString(manifestPath));
    const names = Object.keys({ ...manifest.dependencies, ...manifest.devDependencies });
    for (const name of names) {
      const installed =
        (yield* fs.exists(path.join(cwd, dir, "node_modules", name, "package.json"))) ||
        (yield* fs.exists(path.join(cwd, "node_modules", name, "package.json")));
      if (!installed) {
        skipped.push(dir);
        break;
      }
    }
  }
  return skipped;
});

// Kept workspace directories that a workspace in `skipped` declares as a workspace:
// dependency. Knip does not see the left-out workspace's imports, so an export of
// one of these may look unused when only a left-out workspace uses it.
export const workspacesUsedBySkipped = Effect.fn("knipCheck.workspacesUsedBySkipped")(function* (
  cwd: string,
  skipped: ReadonlyArray<string>,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const names = new Map<string, string>();
  const used = new Set<string>();
  for (const dir of yield* workspaceDirs(cwd)) {
    const manifestPath = path.join(cwd, dir, "package.json");
    if (!(yield* fs.exists(manifestPath))) continue;
    const manifest = yield* decodeManifest(yield* fs.readFileString(manifestPath));
    if (manifest.name !== undefined) names.set(manifest.name, dir);
    if (!skipped.includes(dir)) continue;
    for (const [name, version] of Object.entries({
      ...manifest.dependencies,
      ...manifest.devDependencies,
    })) {
      if (version.startsWith("workspace:")) used.add(name);
    }
  }
  return [...used]
    .flatMap((name) => {
      const dir = names.get(name);
      return dir === undefined || skipped.includes(dir) ? [] : [dir];
    })
    .toSorted();
});

// Staged paths that a run leaving out `skipped` would not check in full.
export const uncheckedStagedFiles = (
  staged: ReadonlyArray<string>,
  skipped: ReadonlyArray<string>,
): ReadonlyArray<string> =>
  skipped.length === 0
    ? []
    : staged.filter(
        (file) => REPO_WIDE_INPUT.test(file) || skipped.some((dir) => file.startsWith(`${dir}/`)),
      );

// Whether knip's stderr has errors, all of them failures to load a config in a left-out
// workspace. Its "ERROR" label may be colored.
export const onlyLeftOutLoadErrors = (stderr: string, skipped: ReadonlyArray<string>) => {
  const errors = stderr.split("\n").filter((line) => line.includes("ERROR"));
  return (
    errors.length > 0 &&
    errors.every(
      (line) =>
        line.endsWith(": Please fix or visit https://knip.dev/reference/known-issues") ||
        skipped.some((dir) => line.includes(`: Error loading ${dir}/`)),
    )
  );
};

// Staged paths, old and new names of a rename both included. None when git fails.
const stagedFiles = Effect.fn("knipCheck.stagedFiles")(function* (cwd: string) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const [output, exitCode] = yield* Effect.scoped(
    Effect.gen(function* () {
      const handle = yield* spawner.spawn(
        ChildProcess.make("git", ["diff", "--cached", "--name-only", "--no-renames", "-z"], {
          cwd,
        }),
      );
      return yield* Effect.all(
        [Stream.mkString(Stream.decodeText(handle.stdout)), handle.exitCode],
        { concurrency: 2 },
      );
    }),
  ).pipe(Effect.orElseSucceed(() => ["", 1] as const));
  if (exitCode !== 0) return Option.none<ReadonlyArray<string>>();
  return Option.some(output.split("\0").filter((file) => file.length > 0));
});

export const knipCheck = Effect.fn("knipCheck")(function* (input: {
  readonly cwd: Option.Option<string>;
  readonly staged: boolean;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const cwd = Option.isSome(input.cwd)
    ? path.resolve(input.cwd.value)
    : yield* path.fromFileUrl(new URL("..", import.meta.url));
  const preprocessor = yield* path.fromFileUrl(new URL("knip-schemas.ts", import.meta.url));
  const cli = path.join(
    path.dirname(yield* path.fromFileUrl(new URL(import.meta.resolve("knip")))),
    "cli.js",
  );

  // Every workspace is checked in CI, without --staged, and when git or a manifest cannot be read.
  const githubActions = yield* Config.String("GITHUB_ACTIONS").pipe(Config.withDefault(""));
  const staged =
    input.staged && githubActions !== "true"
      ? yield* stagedFiles(cwd)
      : Option.none<ReadonlyArray<string>>();
  const uninstalled = Option.isNone(staged)
    ? []
    : yield* uninstalledWorkspaces(cwd).pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
  const unchecked = uncheckedStagedFiles(
    Option.getOrElse(staged, () => []),
    uninstalled,
  );
  if (unchecked.length > 0) {
    yield* Console.error(
      [
        `knip-check: these workspaces have dependencies that are not installed: ${uninstalled.join(", ")}.`,
        "Staged files in them, or that every workspace's result depends on:",
        ...unchecked.map((file) => `  ${file}`),
        "Run pnpm install --frozen-lockfile for every workspace, then commit again.",
      ].join("\n"),
    );
    yield* Effect.sync(() => (process.exitCode = 1));
    return;
  }
  // Exports of a kept workspace that a left-out one uses are judged only when the commit
  // stages a file in it; otherwise CI judges them. Files and dependencies are checked as before.
  const stagedList = Option.getOrElse(staged, (): ReadonlyArray<string> => []);
  const unjudged = (yield* workspacesUsedBySkipped(cwd, uninstalled).pipe(
    Effect.orElseSucceed((): ReadonlyArray<string> => []),
  )).filter((dir) => !stagedList.some((file) => file.startsWith(`${dir}/`)));
  if (uninstalled.length > 0) {
    yield* Console.error(
      `knip-check: left out ${uninstalled.length} workspaces whose dependencies are not installed (CI checks them): ${uninstalled.join(", ")}`,
    );
  }
  if (unjudged.length > 0) {
    yield* Console.error(
      `knip-check: unused exports not judged in ${unjudged.join(", ")}: left-out workspaces use them (CI checks them)`,
    );
  }

  const cacheDir = path.join(cwd, "node_modules/.cache/knip-check");
  const current = yield* fingerprint(cwd, [
    preprocessor,
    yield* path.fromFileUrl(new URL(import.meta.url)),
  ]);
  if (Option.isSome(current)) {
    const stamp = path.join(cacheDir, "fingerprint");
    const stampValue = `${current.value}\n${uninstalled.join("\n")}`;
    const previous = yield* fs.readFileString(stamp).pipe(Effect.orElseSucceed(() => ""));
    if (previous !== stampValue) {
      yield* fs.remove(cacheDir, { recursive: true, force: true });
      yield* fs.makeDirectory(cacheDir, { recursive: true });
      yield* fs.writeFileString(stamp, stampValue);
    }
  }

  const [exitCode, reported] = yield* Effect.scoped(
    Effect.gen(function* () {
      // Each run gets its own count, removed when the run ends, so parallel checks cannot clash.
      const countDir = yield* fs.makeTempDirectoryScoped({ prefix: "knip-check-" });
      const issueCount = path.join(countDir, "issue-count");
      const preprocessorOptions = yield* encodeJson({
        exportWorkspaces: EXPORT_WORKSPACES.filter((dir) => !unjudged.includes(dir)),
        ...(Option.isSome(current) ? { verdicts: path.join(cacheDir, "schemas.json") } : {}),
        issueCount,
      });
      const handle = yield* spawner.spawn(
        ChildProcess.make(
          "node",
          [
            cli,
            "--include",
            "files,dependencies",
            "--exports",
            "--no-config-hints",
            "--preprocessor",
            preprocessor,
            "--preprocessor-options",
            preprocessorOptions,
            ...(Option.isSome(current) ? ["--cache", "--cache-location", cacheDir] : []),
            ...uninstalled.flatMap((dir) => ["--workspace", `!${dir}`]),
          ],
          { cwd, stdin: "inherit", stdout: "inherit", stderr: "pipe" },
        ),
      );
      const shown = handle.stderr.pipe(
        Stream.decodeText,
        Stream.tap((text) => Effect.sync(() => process.stderr.write(text))),
      );
      const [code, errors] = yield* Effect.all([handle.exitCode, Stream.mkString(shown)], {
        concurrency: 2,
      });
      // Knip 6.53 exits 2 when a config fails to load, and a left-out workspace's configs need its
      // missing dependencies. When those are knip's only errors, the issues it reported decide.
      const count =
        code === 2 && onlyLeftOutLoadErrors(errors, uninstalled)
          ? (yield* fs.readFileString(issueCount).pipe(Effect.orElseSucceed(() => ""))).trim()
          : "";
      return [code, count] as const;
    }),
  );
  if (/^\d+$/.test(reported)) {
    yield* Console.error(
      "knip-check: configs of left-out workspaces failed to load; the issues knip reported decide.",
    );
    yield* Effect.sync(() => (process.exitCode = Number(reported) > 0 ? 1 : 0));
    return;
  }
  yield* Effect.sync(() => (process.exitCode = exitCode));
});

const command = Command.make(
  "knip-check",
  {
    cwd: Flag.String("cwd").pipe(
      Flag.withDescription("Project to check instead of this repository."),
      Flag.optional,
    ),
    staged: Flag.Boolean("staged").pipe(
      Flag.withDescription(
        "Pre-commit hook: leave out uninstalled workspaces unless a staged file is in one.",
      ),
      Flag.withDefault(false),
    ),
  },
  knipCheck,
).pipe(Command.withDescription("Report unused files, dependencies and exports."));

if (import.meta.main) {
  Command.run(command, { version: "0.0.0" }).pipe(
    Effect.provide([NodeServices.layer, NodeCrypto.layer]),
    NodeRuntime.runMain,
  );
}
