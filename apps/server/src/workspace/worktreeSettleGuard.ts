import {
  type GitManagerServiceError,
  ThreadId,
  type VcsStatusInput,
  type VcsStatusLocalResult,
  type VcsStatusRemoteResult,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import type * as GitManager from "../git/GitManager.ts";
import * as GitWorkflowService from "../git/GitWorkflowService.ts";

interface WorktreeSettleBlockReason {
  readonly worktreePath: string;
  readonly uncommittedFileCount: number;
  readonly unmergedCommitCount: number;
}

function formatWorktreeSettleBlockedMessage(reason: WorktreeSettleBlockReason): string {
  const parts: Array<string> = [];
  if (reason.uncommittedFileCount > 0) {
    parts.push(
      `${reason.uncommittedFileCount} uncommitted ${reason.uncommittedFileCount === 1 ? "file" : "files"}`,
    );
  }
  if (reason.unmergedCommitCount > 0) {
    parts.push(
      `${reason.unmergedCommitCount} unmerged ${reason.unmergedCommitCount === 1 ? "commit" : "commits"}`,
    );
  }
  const summary = parts.join(" and ");
  const advice =
    reason.uncommittedFileCount > 0 && reason.unmergedCommitCount > 0
      ? "Commit and merge your changes first"
      : reason.uncommittedFileCount > 0
        ? "Commit or discard your changes first"
        : "Merge or push your changes first";
  return `Cannot settle thread: worktree ${reason.worktreePath} has ${summary}. ${advice}, or pass force: true to settle anyway.`;
}

export class WorktreeSettleBlockedError extends Schema.TaggedError<WorktreeSettleBlockedError>()(
  "WorktreeSettleBlockedError",
  {
    threadId: ThreadId,
    worktreePath: Schema.String,
    uncommittedFileCount: Schema.Number,
    unmergedCommitCount: Schema.Number,
  },
) {
  override get message(): string {
    return formatWorktreeSettleBlockedMessage(this);
  }
}

export interface WorktreeSettleGitStatusReader {
  readonly invalidateLocalStatus: (cwd: string) => Effect.Effect<void, never>;
  readonly localStatus: (
    input: VcsStatusInput,
    options?: GitManager.GitLocalStatusOptions,
  ) => Effect.Effect<VcsStatusLocalResult, GitManagerServiceError>;
  readonly remoteStatus: (
    input: VcsStatusInput,
    options?: GitManager.GitRemoteStatusOptions,
  ) => Effect.Effect<VcsStatusRemoteResult | null, GitManagerServiceError>;
}

function computeUnmergedCommitCount(input: {
  readonly isDefaultRef: boolean;
  readonly remote: VcsStatusRemoteResult | null;
  readonly mergedPullRequest: boolean;
}): number {
  const { remote } = input;
  if (remote === null) return 0;
  const aheadOfUpstream = remote.hasUpstream ? Math.max(0, remote.aheadCount) : 0;
  if (input.mergedPullRequest) {
    // A merged PR can look ahead of an unfetched local base ref; only commits beyond the
    // confirmed merged PR head or unpushed upstream commits block settlement.
    if (remote.pr?.state === "merged") {
      return Math.max(Math.max(0, remote.aheadOfDefaultCount ?? 0), aheadOfUpstream);
    }
    return aheadOfUpstream;
  }
  if (input.isDefaultRef) {
    return aheadOfUpstream;
  }
  return Math.max(Math.max(0, remote.aheadOfDefaultCount ?? 0), aheadOfUpstream);
}

const isNotRepositoryError = (error: GitManagerServiceError) =>
  error._tag === "GitCommandError" && error.reason === "not_a_repository";

export const inspectWorktreeForSettle = Effect.fn("worktreeSettleGuard.inspectWorktreeForSettle")(
  function* (input: {
    readonly git: WorktreeSettleGitStatusReader;
    readonly fileSystem: FileSystem.FileSystem;
    readonly path: Path.Path;
    readonly worktreePath: string | null;
    readonly mergedPullRequest?: boolean;
  }) {
    const { worktreePath } = input;
    if (worktreePath === null) return null;
    const exists = yield* input.fileSystem
      .exists(worktreePath)
      .pipe(Effect.orElseSucceed(() => false));
    if (!exists) return null;
    const hasGit = yield* input.fileSystem
      .exists(input.path.join(worktreePath, ".git"))
      .pipe(Effect.orElseSucceed(() => false));
    if (!hasGit) return null;

    yield* input.git.invalidateLocalStatus(worktreePath);
    const local = yield* input.git
      .localStatus({ cwd: worktreePath }, { includeBranchChanges: false })
      .pipe(
        Effect.catchIf(isNotRepositoryError, () => Effect.succeed(null)),
        Effect.catch((cause) =>
          Effect.logWarning("worktree settle guard skipped: failed to read local git status", {
            worktreePath,
            cause,
          }).pipe(Effect.as(null)),
        ),
      );
    if (local === null || !local.isRepo) return null;

    const remote = yield* input.git
      .remoteStatus({ cwd: worktreePath }, { refreshUpstream: false })
      .pipe(
        Effect.catchIf(isNotRepositoryError, () => Effect.succeed(null)),
        Effect.catch((cause) =>
          Effect.logWarning("worktree settle guard skipped: failed to read remote git status", {
            worktreePath,
            cause,
          }).pipe(Effect.as(null)),
        ),
      );

    const uncommittedFileCount =
      local.workingTree.files.length > 0
        ? local.workingTree.files.length
        : local.hasWorkingTreeChanges
          ? 1
          : 0;
    const unmergedCommitCount = computeUnmergedCommitCount({
      isDefaultRef: local.isDefaultRef,
      remote,
      mergedPullRequest: input.mergedPullRequest === true,
    });
    if (uncommittedFileCount === 0 && unmergedCommitCount === 0) {
      return null;
    }
    return {
      worktreePath,
      uncommittedFileCount,
      unmergedCommitCount,
    } satisfies WorktreeSettleBlockReason;
  },
);

export class WorktreeSettleGuard extends Context.Service<
  WorktreeSettleGuard,
  {
    readonly assertCanSettle: (input: {
      readonly threadId: ThreadId;
      readonly worktreePath: string | null;
      readonly mergedPullRequest?: boolean;
    }) => Effect.Effect<void, WorktreeSettleBlockedError>;
  }
>()("t3/workspace/worktreeSettleGuard") {}

export const layerWorktreeSettleGuard = Layer.effect(
  WorktreeSettleGuard,
  Effect.gen(function* () {
    const git = yield* GitWorkflowService.GitWorkflowService;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    return {
      assertCanSettle: Effect.fn("WorktreeSettleGuard.assertCanSettle")(function* (input) {
        const blocked = yield* inspectWorktreeForSettle({
          git,
          fileSystem,
          path,
          worktreePath: input.worktreePath,
          ...(input.mergedPullRequest === undefined
            ? {}
            : { mergedPullRequest: input.mergedPullRequest }),
        });
        if (blocked !== null) {
          return yield* new WorktreeSettleBlockedError({
            threadId: input.threadId,
            ...blocked,
          });
        }
      }),
    };
  }),
);

export const layerWorktreeSettleGuardNoop = Layer.succeed(WorktreeSettleGuard, {
  assertCanSettle: Effect.fn("WorktreeSettleGuard.assertCanSettle")(function () {
    return Effect.void;
  }),
});
