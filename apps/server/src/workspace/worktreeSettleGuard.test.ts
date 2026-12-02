// @effect-diagnostics nodeBuiltinImport:off - real temp git repo fixtures use node:child_process and node:fs.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  ThreadId,
  type VcsStatusLocalResult,
  type VcsStatusRemoteResult,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as GitManager from "../git/GitManager.ts";
import * as GitWorkflowService from "../git/GitWorkflowService.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SourceControlProviderRegistry from "../sourceControl/SourceControlProviderRegistry.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import {
  WorktreeSettleBlockedError,
  WorktreeSettleGuard,
  type WorktreeSettleGitStatusReader,
  inspectWorktreeForSettle,
  layerWorktreeSettleGuard,
} from "./worktreeSettleGuard.ts";

function runGit(cwd: string, args: ReadonlyArray<string>): string {
  return NodeChildProcess.execFileSync("git", args, {
    cwd,
    encoding: "utf8",
    env: {
      ...process.env,
      GIT_AUTHOR_NAME: "Test User",
      GIT_AUTHOR_EMAIL: "test@example.com",
      GIT_COMMITTER_NAME: "Test User",
      GIT_COMMITTER_EMAIL: "test@example.com",
    },
  }).trim();
}

function makeTempGitRepoWithWorktree() {
  const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-settle-guard-"));
  const repoDir = NodePath.join(root, "repo");
  const worktreeDir = NodePath.join(root, "worktree");
  NodeFS.mkdirSync(repoDir, { recursive: true });
  runGit(repoDir, ["init", "-b", "main"]);
  NodeFS.writeFileSync(NodePath.join(repoDir, "README.md"), "hello\n");
  runGit(repoDir, ["add", "README.md"]);
  runGit(repoDir, ["commit", "-m", "initial commit"]);
  runGit(repoDir, ["worktree", "add", "-b", "feat/test", worktreeDir, "main"]);
  return {
    root,
    repoDir,
    worktreeDir,
    cleanup: () => NodeFS.rmSync(root, { recursive: true, force: true }),
  };
}

function makeRealGuardLayer(baseDir: string) {
  const serverConfigLayer = ServerConfig.layerTest(baseDir, { prefix: "t3-settle-guard-" });
  const serverSettingsLayer = ServerSettings.layerTest();
  const gitDriverLayer = GitVcsDriver.layer.pipe(
    Layer.provide(VcsProcess.layer),
    Layer.provide(serverConfigLayer),
    Layer.provide(serverSettingsLayer),
  );
  const gitManagerLayer = GitManager.layer.pipe(
    Layer.provide(Layer.mock(ProjectionStore.ProjectionStoreV2)({})),
    Layer.provide(Layer.mock(ProjectStore.ProjectStoreV2)({})),
    Layer.provide(Layer.mock(PullRequestService.PullRequestService)({})),
    Layer.provide(Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({})),
    Layer.provide(Layer.mock(ProviderRegistry.ProviderRegistry)({})),
    Layer.provide(WorktreeSetupTracker.layer),
    Layer.provide(gitDriverLayer),
    Layer.provide(
      Layer.mock(SourceControlProviderRegistry.SourceControlProviderRegistry)({
        resolveLink: () => undefined,
      }),
    ),
    Layer.provide(Layer.mock(TextGeneration.TextGeneration)({})),
    Layer.provide(serverSettingsLayer),
  );
  const vcsRegistryLayer = VcsDriverRegistry.layer.pipe(
    Layer.provide(
      Layer.mergeAll(gitDriverLayer, VcsProcess.layer, serverConfigLayer, serverSettingsLayer),
    ),
  );
  const gitWorkflowLayer = GitWorkflowService.layer.pipe(
    Layer.provide(vcsRegistryLayer),
    Layer.provide(gitManagerLayer),
    Layer.provide(gitDriverLayer),
  );
  return layerWorktreeSettleGuard.pipe(
    Layer.provide(gitWorkflowLayer),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
}

function makeMockStatusReader(input: {
  readonly local: Partial<VcsStatusLocalResult>;
  readonly remote: Partial<VcsStatusRemoteResult> | null;
}): WorktreeSettleGitStatusReader {
  return {
    invalidateLocalStatus: () => Effect.void,
    localStatus: () =>
      Effect.succeed({
        isRepo: true,
        hasPrimaryRemote: true,
        isDefaultRef: false,
        refName: "feat/test",
        hasWorkingTreeChanges: false,
        workingTree: { files: [], insertions: 0, deletions: 0 },
        ...input.local,
      }),
    remoteStatus: () =>
      Effect.succeed(
        input.remote === null
          ? null
          : {
              hasUpstream: false,
              aheadCount: 0,
              behindCount: 0,
              aheadOfDefaultCount: 0,
              pr: null,
              ...input.remote,
            },
      ),
  };
}

describe("worktreeSettleGuard", () => {
  it.effect(
    "allows clean and merged worktree, blocks dirty or unmerged, and allows removed worktree",
    () =>
      Effect.gen(function* () {
        const fixture = makeTempGitRepoWithWorktree();
        yield* Effect.addFinalizer(() => Effect.sync(() => fixture.cleanup()));
        const guard = yield* WorktreeSettleGuard.pipe(
          Effect.provide(makeRealGuardLayer(fixture.root)),
        );
        const threadId = ThreadId.make("thread:guard-real");

        // Clean worktree at main HEAD settles normally.
        yield* guard.assertCanSettle({ threadId, worktreePath: fixture.worktreeDir });

        // Thread without worktreePath settles normally.
        yield* guard.assertCanSettle({ threadId, worktreePath: null });

        // Dirty worktree blocks with uncommitted file count.
        NodeFS.writeFileSync(NodePath.join(fixture.worktreeDir, "dirty.txt"), "draft\n");
        const dirtyError = yield* guard
          .assertCanSettle({ threadId, worktreePath: fixture.worktreeDir })
          .pipe(Effect.flip);
        expect(dirtyError).toBeInstanceOf(WorktreeSettleBlockedError);
        expect(dirtyError.uncommittedFileCount).toBe(1);
        expect(dirtyError.unmergedCommitCount).toBe(0);
        expect(dirtyError.message).toContain("1 uncommitted file");
        expect(dirtyError.message).toContain(fixture.worktreeDir);
        expect(dirtyError.message).toContain("force: true");

        // Committed but unmerged commit ahead of main blocks with unmerged commit count.
        runGit(fixture.worktreeDir, ["add", "dirty.txt"]);
        runGit(fixture.worktreeDir, ["commit", "-m", "add dirty.txt"]);
        const unmergedError = yield* guard
          .assertCanSettle({ threadId, worktreePath: fixture.worktreeDir })
          .pipe(Effect.flip);
        expect(unmergedError.uncommittedFileCount).toBe(0);
        expect(unmergedError.unmergedCommitCount).toBe(1);
        expect(unmergedError.message).toContain("1 unmerged commit");
        expect(unmergedError.message).toContain("force: true");

        // Both dirty and unmerged reports both counts.
        NodeFS.writeFileSync(NodePath.join(fixture.worktreeDir, "second.txt"), "wip\n");
        const bothError = yield* guard
          .assertCanSettle({ threadId, worktreePath: fixture.worktreeDir })
          .pipe(Effect.flip);
        expect(bothError.uncommittedFileCount).toBe(1);
        expect(bothError.unmergedCommitCount).toBe(1);
        expect(bothError.message).toContain("1 uncommitted file and 1 unmerged commit");

        // Once cleaned and merged into main, settles normally.
        NodeFS.unlinkSync(NodePath.join(fixture.worktreeDir, "second.txt"));
        runGit(fixture.repoDir, ["merge", "--ff-only", "feat/test"]);
        yield* guard.assertCanSettle({ threadId, worktreePath: fixture.worktreeDir });

        // Removed worktree on disk settles normally.
        runGit(fixture.repoDir, ["worktree", "remove", fixture.worktreeDir]);
        yield* guard.assertCanSettle({ threadId, worktreePath: fixture.worktreeDir });
      }),
  );

  it.effect(
    "allows clean merged PR branch without false positives, but still blocks dirty or extra local commits",
    () =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const worktreePath = "/worktrees/merged-pr";

        const cleanMerged = yield* inspectWorktreeForSettle({
          git: makeMockStatusReader({
            local: {
              hasWorkingTreeChanges: false,
              workingTree: { files: [], insertions: 0, deletions: 0 },
            },
            remote: { hasUpstream: false, aheadCount: 2, aheadOfDefaultCount: 2, pr: null },
          }),
          fileSystem,
          path,
          worktreePath,
          mergedPullRequest: true,
        });
        expect(cleanMerged).toBeNull();

        const dirtyMerged = yield* inspectWorktreeForSettle({
          git: makeMockStatusReader({
            local: {
              hasWorkingTreeChanges: true,
              workingTree: {
                files: [{ path: "src/app.ts", insertions: 3, deletions: 1 }],
                insertions: 3,
                deletions: 1,
              },
            },
            remote: { hasUpstream: false, aheadCount: 0, aheadOfDefaultCount: 0, pr: null },
          }),
          fileSystem,
          path,
          worktreePath,
          mergedPullRequest: true,
        });
        expect(dirtyMerged).toEqual({
          worktreePath,
          uncommittedFileCount: 1,
          unmergedCommitCount: 0,
        });

        const extraCommitAfterMergedPr = yield* inspectWorktreeForSettle({
          git: makeMockStatusReader({
            local: {
              hasWorkingTreeChanges: false,
              workingTree: { files: [], insertions: 0, deletions: 0 },
            },
            remote: { hasUpstream: true, aheadCount: 1, aheadOfDefaultCount: 3, pr: null },
          }),
          fileSystem,
          path,
          worktreePath,
          mergedPullRequest: true,
        });
        expect(extraCommitAfterMergedPr).toEqual({
          worktreePath,
          uncommittedFileCount: 0,
          unmergedCommitCount: 1,
        });
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            FileSystem.layerNoop({
              exists: (p) =>
                Effect.succeed(p === "/worktrees/merged-pr" || p === "/worktrees/merged-pr/.git"),
            }),
            Path.layer,
          ),
        ),
      ),
  );
});
