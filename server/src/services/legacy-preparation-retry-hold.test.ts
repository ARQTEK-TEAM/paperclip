import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import express from "express";
import request from "supertest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, environmentLeases, environments, executionWorkspaces,
  heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { drainHeartbeatRunsToQuiescence } from "../__tests__/helpers/drain-heartbeat-runs.js";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { requestTaskRetry } from "./task-retry.js";
import { heartbeatService } from "./heartbeat.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { admitExplicitNativeContinuation } from "./explicit-native-continuation.js";
import { terminalizeLegacyExecution } from "./legacy-execution-recovery.js";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/registry.js";
import type { ServerAdapterModule } from "../adapters/types.js";

describe("Retry of a legacy preparation that automatic recovery stopped", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    postgres = await startEmbeddedPostgresTestDatabase("legacy-preparation-retry-");
    db = createDb(postgres.connectionString);
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

  async function seed() {
    const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID();
    const parentId = randomUUID(), sourceId = randomUUID(), actionId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    const actorId = "board", now = Date.now(), error = "Worker process exited (code=null, signal=SIGKILL)";
    const controllerProcess = { pid: 3, bootId: randomUUID(), hostHash: "f".repeat(32), processStartedAt: new Date(now - 3_600_000).toISOString() };
    await db.insert(companies).values({ id: companyId, name: "Legacy preparation", issuePrefix: `L${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Repair a failed run", status: "blocked", assigneeAgentId: agentId });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId,
      mode: "isolated_workspace", strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox" });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRuns).values({ id: parentId, companyId, agentId, issueId, status: "failed",
      runtimeMode: "legacy", errorCode: "environment_provider_unavailable", executionStage: "preparing",
      createdAt: new Date(now - 600_000), startedAt: new Date(now - 590_000), finishedAt: new Date(now - 400_000),
      contextSnapshot: { issueId }, runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } },
      resultJson: { stopReason: "adapter_failed", executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    const scheduledRetryAt = new Date(now - 300_000);
    const [source] = await db.insert(heartbeatRuns).values({ id: sourceId, companyId, agentId, issueId, status: "failed",
      runtimeMode: "legacy", errorCode: "setup_failed", error, executionStage: "preparing", invocationSource: "automation",
      createdAt: new Date(now - 360_000), startedAt: new Date(now - 250_000), finishedAt: new Date(now - 200_000),
      retryOfRunId: parentId, scheduledRetryAt, scheduledRetryAttempt: 2, scheduledRetryReason: "transient_failure",
      controllerBootId: controllerProcess.bootId, controllerProcess,
      usageJson: { ledgerScope: { issueId, projectId: null, billingCode: null } },
      contextSnapshot: { issueId, taskId: issueId, retryOfRunId: parentId, retryReason: "transient_failure",
        scheduledRetryAt: scheduledRetryAt.toISOString(), scheduledRetryAttempt: 2, wakeReason: "transient_failure_retry" },
      runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" },
        chatControlRecoveryAdmission: { phase: "required", runId: sourceId, agentId, issueId, version: 1, companyId } },
      resultJson: { stopReason: "adapter_failed", failureCause: "JsonRpcCallError", timeoutFired: false, timeoutSource: "config",
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false }, timeoutConfigured: false, effectiveTimeoutSec: 0 },
    }).returning();
    const event = { companyId, agentId, runId: sourceId, stream: "system" };
    await db.insert(heartbeatRunEvents).values([
      { ...event, seq: 1, eventType: "lifecycle", level: "info", createdAt: new Date(scheduledRetryAt.getTime() + 200),
        message: "Scheduled retry became due and was promoted to the queued run pool",
        payload: { scheduledRetryAt: scheduledRetryAt.toISOString(), scheduledRetryReason: "transient_failure", scheduledRetryAttempt: 2 } },
      { ...event, seq: 2, eventType: "error", level: "error", message: error },
      { ...event, seq: 3, eventType: "lifecycle", level: "info", message: "task.run.measured",
        payload: { phase: "task.run.measured", outcome: "failed", durationMs: 141_150, durableSettlement: true } },
      { ...event, seq: 4, eventType: "lifecycle", level: "warn",
        message: "Automatic recovery stopped. Recorded work is preserved; actions with unverified outcomes will not be repeated.",
        payload: { cause: "legacy_execution_requires_reconciliation", replay: "blocked", recoveryActionId: actionId,
          automaticRecovery: "preserve_without_replay_v1" } },
    ]);
    const releasedAt = new Date(now - 150_000);
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: sourceId,
      executionWorkspaceId: workspaceId, provider: "daytona", providerLeaseId, status: "expired",
      leasePolicy: "reuse_by_environment", releasedAt, cleanupStatus: "success", failureReason: "pending_cleanup_retry",
      metadata: { pendingCleanupInFlight: false, remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
        companyId, runId: sourceId, leaseId, provider: "daytona", providerLeaseId, state: "destroyed",
        confirmedAt: releasedAt.toISOString() } } });
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", cause: "legacy_execution_requires_reconciliation", fingerprint: sourceId,
      status: "resolved", outcome: "blocked",
      nextAction: "Automatic recovery stopped. Recorded work is preserved; actions with unverified outcomes will not be repeated.",
      evidence: { runId: sourceId, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running" });
    return { companyId, issueId, agentId, actorId, source, actionId, leaseId };
  }

  it("starts the person's Retry after the automatic retries found the task's Git repository in use each time", async () => {
    const f = await seed();
    await db.update(heartbeatRuns).set({ errorCode: "workspace_repository_busy", resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } })
      .where(eq(heartbeatRuns.id, f.source.id));
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      Object.assign(req, { actor: { type: "board", userId: f.actorId, companyIds: [f.companyId], source: "local_implicit", isInstanceAdmin: true } });
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const answer = await request(app).post(`/api/issues/${f.issueId}/retry`).send({ observedRunId: f.source.id, idempotencyKey: randomUUID() });
    expect([200, 202]).toContain(answer.status);
    expect(answer.body).toMatchObject({ accepted: true });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, answer.body.requestId));
    expect(wake).toMatchObject({ status: "coalesced", runId: expect.any(String) });
    const [successor] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake!.runId!));
    expect(successor).toMatchObject({ status: "queued", contextSnapshot: { previousRunId: f.source.id } });
  });

  it("starts the person's Retry once the stopped preparation's sandbox is destroyed", async () => {
    const f = await seed();
    const blocker = await getExecutionBlocker(db, f.companyId, f.issueId);
    expect(blocker).toMatchObject({ cause: "legacy_execution_requires_reconciliation", canRetry: true });
    const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: f.actorId,
      observedRunId: f.source.id, idempotencyKey: randomUUID(), actorSource: "local_implicit" });
    expect(receipt).toMatchObject({ accepted: true });
    const heartbeat = heartbeatService(db);
    await heartbeat.resumeTaskRetry(f.companyId, receipt.requestId!);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
    expect(wake.payload?.executionWait).toBeUndefined();
    expect(wake).toMatchObject({ status: "coalesced", runId: expect.any(String) });
    const [successor] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.runId!));
    expect(successor.status).toBe("queued");
    expect(successor.contextSnapshot).toMatchObject({ previousRunId: f.source.id, taskRetryRequestId: receipt.requestId });
  });

  // Staging shape: a setup failure during preparation. The failed preparation had restored the task's saved
  // version into its sandbox, and workspace settlement handed the workspace on
  // unchanged (reference `saved`, unchanged-baseline receipt for this run).
  // No copy-back is owed, so the person's Retry must start.
  it("starts the person's Retry when the stopped preparation handed its remote workspace on unchanged", async () => {
    const f = await seed();
    const workspaceId = randomUUID(), snapshotId = randomUUID();
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId));
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId: f.companyId, sourceIssueId: f.issueId,
      mode: "isolated_workspace", strategyType: "git_worktree", name: "Remote workspace", providerType: "git_worktree",
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 4, location: null, dirty: false,
        writerRunId: null, snapshotId, source: { kind: "git", repoUrl: "https://github.com/paperclipai/paperclip.git",
          ref: "a".repeat(40), branchMode: "create", branchName: "L-1-change" } },
      remoteWorkspaceUnchangedBaseline: { schema: "paperclip.remote-workspace-unchanged-baseline.v1", epoch: 4,
        runId: f.source.id, snapshotId, releasedAt: new Date().toISOString() } } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...f.source.runnerProfileJson,
      remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId: f.leaseId,
        providerLeaseId: lease!.providerLeaseId!, remoteCwd: "/fixture", epoch: 4, state: "saved", snapshotId } } })
      .where(eq(heartbeatRuns.id, f.source.id));
    const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: f.actorId,
      observedRunId: f.source.id, idempotencyKey: randomUUID(), actorSource: "local_implicit" });
    expect(receipt).toMatchObject({ accepted: true });
    await heartbeatService(db).resumeTaskRetry(f.companyId, receipt.requestId!);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
    expect(wake.payload?.executionWait).toBeUndefined();
    expect(wake).toMatchObject({ status: "coalesced", runId: expect.any(String) });
  });

  it.each(["restore_failed", "held_location", "comment_wake_marker", "all", "attached_after_refusal"] as const)(
    "starts the person's Retry of a recovered setup failure: %s", async variant => {
      const f = await seed();
      const all = variant === "all" || variant === "attached_after_refusal";
      const workspaceId = randomUUID(), snapshotId = randomUUID();
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId));
      await db.insert(executionWorkspaces).values({ id: workspaceId, companyId: f.companyId, sourceIssueId: f.issueId,
        mode: "isolated_workspace", strategyType: "git_worktree", name: "Remote workspace", providerType: "git_worktree",
        metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 4, dirty: false, writerRunId: null, snapshotId,
          location: all || variant === "held_location" ? { environmentId: randomUUID(), leaseId: f.leaseId,
            providerLeaseId: lease!.providerLeaseId!, remoteCwd: "/fixture" } : null,
          source: { kind: "git", repoUrl: "https://github.com/paperclipai/paperclip.git",
            ref: "a".repeat(40), branchMode: "create", branchName: "L-1-change" } },
        remoteWorkspaceUnchangedBaseline: { schema: "paperclip.remote-workspace-unchanged-baseline.v1", epoch: 4,
          runId: f.source.id, snapshotId, releasedAt: new Date().toISOString() } } });
      await db.update(heartbeatRuns).set({
        runnerProfileJson: { ...f.source.runnerProfileJson,
          ...(all || variant === "comment_wake_marker" ? { aiConnectionNonAssigneeCommentWake: true } : {}),
          remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId: f.leaseId,
            providerLeaseId: lease!.providerLeaseId!, remoteCwd: "/fixture", epoch: 4, state: "saved", snapshotId } },
        ...(all || variant === "restore_failed" ? { resultJson: { ...f.source.resultJson, workspaceRestoreFailure: "restore_failed",
          workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [f.leaseId] } } } : {}),
      }).where(eq(heartbeatRuns.id, f.source.id));
      let earlier: string | undefined;
      if (variant === "attached_after_refusal") {
        await db.update(environmentLeases).set({ metadata: { pendingCleanupInFlight: false } }).where(eq(environmentLeases.id, f.leaseId));
        const refused = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: f.actorId,
          observedRunId: f.source.id, idempotencyKey: randomUUID(), actorSource: "local_implicit" });
        await heartbeatService(db).resumeTaskRetry(f.companyId, refused.requestId!);
        const [held] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, refused.requestId!));
        expect(held).toMatchObject({ status: "deferred_issue_execution",
          payload: { executionWait: { reason: "previous_execution_unverified" } } });
        await db.update(environmentLeases).set({ metadata: lease!.metadata }).where(eq(environmentLeases.id, f.leaseId));
        earlier = refused.requestId!;
      }
      const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: f.actorId,
        observedRunId: f.source.id, idempotencyKey: randomUUID(), actorSource: "local_implicit" });
      expect(receipt).toMatchObject({ accepted: true });
      if (earlier) expect(receipt.requestId).toBe(earlier);
      await heartbeatService(db).resumeTaskRetry(f.companyId, receipt.requestId!);
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
      expect(wake).toMatchObject({ status: "coalesced", runId: expect.any(String) });
      if (!earlier) expect(wake.payload?.executionWait).toBeUndefined();
    });

  it.each(["foreign_hold", "provider_event", "unstopped_lease", "unsaved_remote_workspace"] as const)(
    "keeps the Retry held when the stopped preparation is not proven: %s", async gate => {
      const f = await seed();
      if (gate === "foreign_hold") {
        const [other] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
          kind: "active_run_watchdog", cause: "legacy_execution_requires_reconciliation", fingerprint: randomUUID(),
          status: "resolved", outcome: "blocked", nextAction: "Other run.",
          evidence: { runId: randomUUID(), automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } }).returning();
        await db.update(heartbeatRunEvents).set({ payload: { cause: "legacy_execution_requires_reconciliation", replay: "blocked",
          recoveryActionId: other.id, automaticRecovery: "preserve_without_replay_v1" } })
          .where(and(eq(heartbeatRunEvents.runId, f.source.id), eq(heartbeatRunEvents.seq, 4)));
      }
      if (gate === "provider_event") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId,
        runId: f.source.id, seq: 5, eventType: "tool.execution.started", stream: "system" });
      if (gate === "unstopped_lease") await db.update(environmentLeases).set({ metadata: { pendingCleanupInFlight: false } })
        .where(eq(environmentLeases.id, f.leaseId));
      if (gate === "unsaved_remote_workspace") await db.update(heartbeatRuns).set({ runnerProfileJson: {
        ...f.source.runnerProfileJson, remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: randomUUID(),
          leaseId: f.leaseId, providerLeaseId: randomUUID(), remoteCwd: "/fixture", epoch: 1, state: "prepared", snapshotId: null } } })
        .where(eq(heartbeatRuns.id, f.source.id));
      const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: f.actorId,
        observedRunId: f.source.id, idempotencyKey: randomUUID(), actorSource: "local_implicit" });
      await heartbeatService(db).resumeTaskRetry(f.companyId, receipt.requestId!);
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
      expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
      expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.status, "queued")))).toHaveLength(0);
    });

  /** A run that failed before its adapter started, held after the automatic retries. */
  async function seedUnstarted(adapterType: string, adapterConfig: Record<string, unknown> = {}) {
    const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), now = Date.now();
    await db.insert(companies).values({ id: companyId, name: "Unstarted run", issuePrefix: `U${companyId.slice(0, 6)}` });
    await db.insert(authUsers).values({ id: "board", name: "Board", email: "board@example.com", emailVerified: true,
      createdAt: new Date(now), updatedAt: new Date(now) }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "board", status: "active", membershipRole: "admin" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType, adapterConfig, status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue a failed start", status: "blocked", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, status: "failed", runtimeMode: "legacy",
      errorCode: "setup_failed", error: "Setup failed", executionStage: "preparing", createdAt: new Date(now - 10_000),
      startedAt: new Date(now - 9_000), finishedAt: new Date(now - 5_000), contextSnapshot: { issueId },
      runnerProfileJson: { adapterDispatch: { adapterType } },
      resultJson: { stopReason: "adapter_failed", executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    const [existing] = await db.select().from(environments).where(eq(environments.driver, "local"));
    const environment = existing ?? (await db.insert(environments).values({ name: "Local", driver: "local" }).returning())[0]!;
    await db.insert(environmentLeases).values({ companyId, environmentId: environment.id, issueId, heartbeatRunId: runId,
      provider: "local", status: "failed", releasedAt: new Date(now - 5_000), cleanupStatus: "success" });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${runId}`,
      status: "resolved", outcome: "blocked", nextAction: "Press Retry.",
      evidence: { runId, automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", actionOutcome: "unknown" } } });
    return { companyId, issueId, agentId, runId };
  }

  async function retryUnstarted(f: Awaited<ReturnType<typeof seedUnstarted>>) {
    const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: "board",
      observedRunId: f.runId, idempotencyKey: randomUUID(), actorSource: "local_implicit" });
    await heartbeatService(db).resumeTaskRetry(f.companyId, receipt.requestId!);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
    return wake!;
  }
  const occupyAgent = (f: { companyId: string; agentId: string }) =>
    db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running" });

  it.each(["process", "http", "openclaw_gateway", "external_plugin", "claude_local", "paperclip_runner"])(
    "starts the person's Retry of a run that failed before it started: %s", async adapterType => {
      const f = await seedUnstarted(adapterType);
      await occupyAgent(f);
      const wake = await retryUnstarted(f);
      expect(wake.payload?.executionWait).toBeUndefined();
      expect(wake).toMatchObject({ status: "coalesced", runId: expect.any(String) });
      const [successor] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.runId!));
      expect(successor).toMatchObject({ status: "queued", contextSnapshot: { previousRunId: f.runId } });
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    });

  it("runs the agent's work after Retry, past an invocation record whose process never spawned", async () => {
    const f = await seedUnstarted("process", { command: process.execPath, args: ["-e", "console.log('continued')"] });
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq: 1,
      eventType: "adapter.invoke", stream: "system", payload: { adapterType: "process" } });
    const wake = await retryUnstarted(f);
    expect(wake).toMatchObject({ status: "coalesced", runId: expect.any(String) });
    await vi.waitFor(async () => {
      const [successor] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.runId!));
      expect(successor).toMatchObject({ status: "succeeded", stdoutExcerpt: expect.stringContaining("continued") });
    }, { timeout: 20_000, interval: 100 });
    await drainHeartbeatRunsToQuiescence(db, heartbeatService(db));
  }, 30_000);

  it.each(["no_certificate", "process_identity", "tool_event", "open_lease", "second_started_run"] as const)(
    "names why Retry cannot repeat a process run that may have started: %s", async gate => {
      const f = await seedUnstarted("process");
      await occupyAgent(f);
      const source = eq(heartbeatRuns.id, f.runId);
      if (gate === "no_certificate") await db.update(heartbeatRuns).set({ resultJson: { stopReason: "adapter_failed" } }).where(source);
      if (gate === "process_identity") await db.update(heartbeatRuns).set({ processPid: 2_147_483_000 }).where(source);
      if (gate === "tool_event") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId,
        runId: f.runId, seq: 1, eventType: "tool.execution.started", stream: "system" });
      if (gate === "open_lease") await db.update(environmentLeases).set({ status: "pending_cleanup" })
        .where(eq(environmentLeases.heartbeatRunId, f.runId));
      if (gate === "second_started_run") {
        const earlierId = randomUUID(), at = new Date(Date.now() - 60_000);
        await db.insert(heartbeatRuns).values({ id: earlierId, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
          status: "failed", runtimeMode: "legacy", errorCode: "adapter_failed", createdAt: at, startedAt: at, finishedAt: at,
          contextSnapshot: { issueId: f.issueId }, runnerProfileJson: { adapterDispatch: { adapterType: "process" } } });
        await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
          cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${earlierId}`,
          status: "resolved", outcome: "blocked", nextAction: "Press Retry.",
          evidence: { runId: earlierId, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
      }
      expect(await retryUnstarted(f)).toMatchObject({ status: "deferred_issue_execution", runId: null,
        payload: { executionWait: { reason: "previous_execution_unverified" } } });
    });

  const DEAD_PID = 2_147_483_000;
  /** A run whose agent was already working when a graceful server shutdown stopped it. */
  async function seedShutdownInterrupted(adapterType: string) {
    const f = await seedUnstarted(adapterType);
    await db.update(heartbeatRuns).set({ status: "interrupted", errorCode: "server_shutdown_interrupted", signal: "SIGTERM",
      error: "Interrupted by graceful server shutdown (SIGTERM)", executionStage: "dispatching",
      processPid: DEAD_PID, processStartedAt: new Date(Date.now() - 8_000), resultJson: { stopReason: "interrupted" },
    }).where(eq(heartbeatRuns.id, f.runId));
    await db.insert(heartbeatRunEvents).values([
      { companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq: 1, eventType: "adapter.invoke", stream: "system", payload: { adapterType } },
      { companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq: 2, eventType: "tool.execution.started", stream: "system" },
    ]);
    return f;
  }
  async function withExternalAdapter(extra: Partial<ServerAdapterModule>, run: (type: string) => Promise<void>) {
    const type = `external_agent_${randomUUID().slice(0, 8)}`;
    registerServerAdapter({ type, execute: async () => { throw new Error("not dispatched"); },
      testEnvironment: async () => { throw new Error("not tested"); }, ...extra });
    try { await run(type); } finally { unregisterServerAdapter(type); }
  }
  const sessionCodec: ServerAdapterModule["sessionCodec"] = { deserialize: () => null, serialize: () => null };

  it("continues an external agent that a server shutdown stopped while it was working", async () => {
    await withExternalAdapter({ sessionCodec }, async type => {
      const f = await seedShutdownInterrupted(type);
      await occupyAgent(f);
      const wake = await retryUnstarted(f);
      expect(wake.payload?.executionWait).toBeUndefined();
      expect(wake).toMatchObject({ status: "coalesced", runId: expect.any(String) });
      const [successor] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.runId!));
      expect(successor).toMatchObject({ status: "queued", contextSnapshot: { previousRunId: f.runId } });
      // The earlier actions stay unknown: the new turn has to check them.
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      expect(hold!.evidence).toMatchObject({ automaticRecovery: { actionOutcome: "unknown", replay: "explicit_user_continuation" } });
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    });
  });

  it("starts a Retry that an older server refused, without another click", async () => {
    await withExternalAdapter({ sessionCodec }, async type => {
      const f = await seedShutdownInterrupted(type);
      await occupyAgent(f);
      const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: "board",
        observedRunId: f.runId, idempotencyKey: randomUUID(), actorSource: "local_implicit" });
      const saved = eq(agentWakeupRequests.id, receipt.requestId!);
      await db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait}',
        '{"reason":"previous_execution_unverified","message":"Unverified."}'::jsonb)` }).where(saved);
      await heartbeatService(db).resumeExecutionWaitComments();
      expect((await db.select().from(agentWakeupRequests).where(saved))[0]).toMatchObject({ status: "coalesced", runId: expect.any(String) });
    });
  });

  it.each([
    ["the process is still alive", { sessionCodec }, { processPid: process.pid }, "process_running"],
    ["no process was recorded", { sessionCodec }, { processPid: null, processStartedAt: null }, "process_identity_missing"],
    ["the adapter keeps no conversation", {}, {}, "previous_execution_unverified"],
    ["the adapter's work runs on another host", { sessionCodec, startsNoHostProcess: true }, {}, "previous_execution_unverified"],
  ] as const)("holds a Retry of an interrupted external run when %s", async (_name, adapter, run, reason) => {
    await withExternalAdapter(adapter, async type => {
      const f = await seedShutdownInterrupted(type);
      await occupyAgent(f);
      if (Object.keys(run).length) await db.update(heartbeatRuns).set(run).where(eq(heartbeatRuns.id, f.runId));
      expect(await retryUnstarted(f)).toMatchObject({ status: "deferred_issue_execution", runId: null,
        payload: { executionWait: { reason } } });
    });
  });

  it("does not repeat an interrupted process run", async () => {
    const f = await seedShutdownInterrupted("process");
    await occupyAgent(f);
    expect(await retryUnstarted(f)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { reason: "previous_execution_unverified" } } });
  });

  /** An automatic repair run that the dispatch gate cancelled because the task had already moved on. */
  async function addSuppressedRepair(f: Awaited<ReturnType<typeof seedUnstarted>>, adapterType: string, status = "cancelled") {
    const id = randomUUID(), at = new Date(Date.now() - 1_000);
    const [run] = await db.insert(heartbeatRuns).values({ id, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, status,
      runtimeMode: "legacy", executionStage: "dispatching", createdAt: at, startedAt: at,
      runnerProfileJson: { adapterDispatch: { adapterType } }, contextSnapshot: { issueId: f.issueId, legacyDispositionEpisode: { id: f.runId } },
      ...(status === "cancelled" ? { finishedAt: new Date(), errorCode: "legacy_disposition_repair_suppressed",
        error: "Disposition repair suppressed: recorded_disposition" } : {}) }).returning();
    return run!;
  }
  /** The hold that an older server recorded for the suppressed repair, replacing the interrupted run's own hold. */
  async function holdOnSuppressedRepair(f: Awaited<ReturnType<typeof seedUnstarted>>, adapterType: string) {
    const repair = await addSuppressedRepair(f, adapterType);
    await db.update(issueRecoveryActions).set({ fingerprint: `legacy-execution:${repair.id}`,
      evidence: { runId: repair.id, automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", actionOutcome: "unknown" } },
    }).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    return repair;
  }

  it("records no recovery hold for a repair run that was cancelled before dispatch", async () => {
    const f = await seedUnstarted("process");
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    const repair = await addSuppressedRepair(f, "process", "running");
    const updated = await terminalizeLegacyExecution({ db, run: repair, status: "cancelled", fromStatuses: ["running"], reconcileIfNeeded: true,
      patch: { finishedAt: new Date(), errorCode: "legacy_disposition_repair_suppressed", error: "Disposition repair suppressed: recorded_disposition" } });
    expect(updated).toMatchObject({ status: "cancelled" });
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toEqual([]);
  });

  it.each(["external", "claude_local"])("continues the interrupted run past a hold on a cancelled repair run: %s", async kind => {
    await withExternalAdapter({ sessionCodec }, async external => {
      const type = kind === "external" ? external : kind;
      const f = await seedShutdownInterrupted(type);
      await holdOnSuppressedRepair(f, type);
      await occupyAgent(f);
      const wake = await retryUnstarted(f);
      expect(wake.payload?.executionWait).toBeUndefined();
      expect(wake).toMatchObject({ status: "coalesced", runId: expect.any(String) });
      const [successor] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.runId!));
      expect(successor).toMatchObject({ contextSnapshot: { previousRunId: f.runId } });
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    });
  });

  it.each(["interrupted_hold", "both_holds"])("starts a new message after the interrupted run: %s", async holds => {
    await withExternalAdapter({ sessionCodec }, async type => {
      const f = await seedShutdownInterrupted(type);
      if (holds === "both_holds") {
        const repair = await addSuppressedRepair(f, type);
        await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
          cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${repair.id}`, status: "resolved", outcome: "blocked",
          nextAction: "Press Retry.", evidence: { runId: repair.id, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
      }
      // The repair run may still have been settling when the person wrote.
      const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
        authorUserId: "board", body: "Please continue", createdAt: new Date(Date.now() - 500) }).returning();
      expect(await admitExplicitNativeContinuation({ db, companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
        actorType: "user", actorId: "board", reason: "issue_commented", commentId: comment!.id, successorRunId: randomUUID() }))
        .toMatchObject({ previousRunId: f.runId, commentId: comment!.id });
    });
  });

  it.each(["process_running", "repair_recorded_work"])("still holds behind a cancelled repair run when %s", async gate => {
    await withExternalAdapter({ sessionCodec }, async type => {
      const f = await seedShutdownInterrupted(type);
      const repair = await holdOnSuppressedRepair(f, type);
      await occupyAgent(f);
      if (gate === "process_running") await db.update(heartbeatRuns).set({ processPid: process.pid }).where(eq(heartbeatRuns.id, f.runId));
      else await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: repair.id, seq: 1,
        eventType: "tool.execution.started", stream: "system" });
      expect(await retryUnstarted(f)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    });
  });

  // The Retry answer must never say "accepted" for a request that admission
  // refuses for a reason another click cannot change. Here the stopped
  // preparation recorded a provider event, so its outcome is really unknown.
  it("answers a refused Retry with its refusal instead of accepted, and keeps the request saved", async () => {
    const f = await seed();
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId,
      runId: f.source.id, seq: 5, eventType: "tool.execution.started", stream: "system" });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: "board-user",
      status: "active", membershipRole: "admin" });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: "board-user", companyIds: [f.companyId],
        memberships: [{ companyId: f.companyId, membershipRole: "admin", status: "active" }],
        isInstanceAdmin: false, source: "session" } as Express.Request["actor"];
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const res = await request(app).post(`/api/issues/${f.issueId}/retry`)
      .send({ idempotencyKey: randomUUID(), observedRunId: f.source.id });
    expect(res.status).toBe(200);
    expect(res.body).toMatchObject({ accepted: false, requestId: expect.any(String),
      refused: { reason: "previous_execution_unverified", message: expect.stringContaining("can't confirm") } });
    // The saved request still starts by itself if the gate clears later.
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, res.body.requestId));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
  }, 60_000);
});
