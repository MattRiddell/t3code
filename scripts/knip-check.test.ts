import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  onlyLeftOutLoadErrors,
  uncheckedStagedFiles,
  uninstalledWorkspaces,
  workspacesUsedBySkipped,
} from "./knip-check.ts";

describe("knip-check workspace scope", () => {
  it.layer(NodeServices.layer)((it) => {
    it.effect("leaves out only workspaces with a declared dependency not installed", () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped();
        const write = (file: string, content: string) =>
          Effect.gen(function* () {
            yield* fs.makeDirectory(path.dirname(path.join(root, file)), { recursive: true });
            yield* fs.writeFileString(path.join(root, file), content);
          });
        const installed = (dir: string, name: string) =>
          write(path.join(dir, "node_modules", name, "package.json"), "{}");

        yield* write("pnpm-workspace.yaml", "packages:\n  - apps/*\n  - scripts\n");
        yield* write(
          "apps/server/package.json",
          JSON.stringify({ dependencies: { effect: "1" }, devDependencies: { "@scope/a": "1" } }),
        );
        yield* write("apps/mobile/package.json", JSON.stringify({ dependencies: { expo: "1" } }));
        yield* write(
          "apps/desktop/package.json",
          JSON.stringify({ dependencies: { effect: "1" }, devDependencies: { electron: "1" } }),
        );
        yield* write("apps/empty/package.json", "{}");
        yield* fs.makeDirectory(path.join(root, "apps/no-manifest"), { recursive: true });
        yield* write("scripts/package.json", JSON.stringify({ dependencies: { effect: "1" } }));
        yield* installed("", "effect");
        yield* installed("apps/server", "@scope/a");

        assert.deepStrictEqual(yield* uninstalledWorkspaces(root), ["apps/desktop", "apps/mobile"]);

        yield* installed("apps/desktop", "electron");
        yield* installed("", "expo");
        assert.deepStrictEqual(yield* uninstalledWorkspaces(root), []);
      }),
    );

    it.effect("names kept workspaces that a left-out workspace depends on", () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped();
        const write = (file: string, content: unknown) =>
          Effect.gen(function* () {
            yield* fs.makeDirectory(path.dirname(path.join(root, file)), { recursive: true });
            yield* fs.writeFileString(path.join(root, file), JSON.stringify(content));
          });

        yield* fs.writeFileString(
          path.join(root, "pnpm-workspace.yaml"),
          "packages:\n  - apps/*\n  - packages/*\n",
        );
        yield* write("apps/server/package.json", {
          name: "t3",
          dependencies: { "@t/contracts": "workspace:*" },
        });
        yield* write("apps/mobile/package.json", {
          name: "mobile",
          dependencies: { "@t/client": "workspace:*", expo: "1", "@t/kit": "workspace:^" },
          devDependencies: { "@t/shared": "workspace:*", "@t/gone": "workspace:*" },
        });
        yield* write("apps/kit/package.json", { name: "@t/kit" });
        yield* write("packages/client/package.json", { name: "@t/client" });
        yield* write("packages/contracts/package.json", { name: "@t/contracts" });
        yield* write("packages/shared/package.json", { name: "@t/shared" });

        assert.deepStrictEqual(yield* workspacesUsedBySkipped(root, ["apps/kit", "apps/mobile"]), [
          "packages/client",
          "packages/shared",
        ]);
        assert.deepStrictEqual(yield* workspacesUsedBySkipped(root, []), []);
      }),
    );

    it.effect("fails when the workspace list cannot be read", () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const root = yield* fs.makeTempDirectoryScoped();
        const result = yield* Effect.exit(uninstalledWorkspaces(root));
        assert.strictEqual(result._tag, "Failure");
      }),
    );
  });

  it("refuses staged files in a left-out workspace or in a repo-wide knip input", () => {
    const skipped = ["apps/mobile", "apps/mobile-nitro/Modules/T3Clerk"];
    assert.deepStrictEqual(
      uncheckedStagedFiles(
        [
          "apps/server/src/index.ts",
          "apps/mobile/app.config.ts",
          "apps/mobile-nitro/Modules/T3Clerk/index.ts",
          "apps/mobile-nitro/index.ts",
          "apps/mobileish/x.ts",
          "knip.jsonc",
          "package.json",
          "apps/server/package.json",
          "pnpm-workspace.yaml",
          "tsconfig.base.json",
          "patches/x.patch",
          "scripts/knip-schemas.ts",
          "scripts/knip-check.ts",
        ],
        skipped,
      ),
      [
        "apps/mobile/app.config.ts",
        "apps/mobile-nitro/Modules/T3Clerk/index.ts",
        "knip.jsonc",
        "package.json",
        "pnpm-workspace.yaml",
        "tsconfig.base.json",
        "patches/x.patch",
        "scripts/knip-schemas.ts",
      ],
    );
    assert.deepStrictEqual(uncheckedStagedFiles(["knip.jsonc", "apps/mobile/x.ts"], []), []);
  });

  it("accepts knip errors only when every one loads a left-out workspace's config", () => {
    const skipped = ["apps/mobile", "apps/marketing"];
    const fix = "ERROR: Please fix or visit https://knip.dev/reference/known-issues";
    const mobile =
      "\u001b[31mERROR\u001b[39m: Error loading apps/mobile/app.config.ts (File not found.)";
    const marketing = "ERROR: Error loading apps/marketing/vite.config.ts (File not found.)";
    assert.isTrue(onlyLeftOutLoadErrors(["note", mobile, fix, marketing, fix].join("\n"), skipped));
    assert.isFalse(onlyLeftOutLoadErrors("note\n", skipped));
    assert.isFalse(
      onlyLeftOutLoadErrors(
        [mobile, "ERROR: Error loading apps/server/vite.config.ts (x)", fix].join("\n"),
        skipped,
      ),
    );
    assert.isFalse(
      onlyLeftOutLoadErrors(
        [mobile, "ERROR: Error loading apps/mobileish/vite.config.ts (x)"].join("\n"),
        skipped,
      ),
    );
    assert.isFalse(
      onlyLeftOutLoadErrors([mobile, "ERROR: Unhandled rejection (x)"].join("\n"), skipped),
    );
    assert.isFalse(onlyLeftOutLoadErrors(mobile, []));
  });
});
