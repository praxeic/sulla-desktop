// Sulla Desktop · https://sulladesktop.com
// Copyright (c) 2025-2026 Praxeic Inc.
// SPDX-License-Identifier: GPL-2.0-or-later

import '../../Support/TestHomeEnv';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { injectSteer } from '../../../utils/steerChannel';

vi.mock('electron', () => ({ app: { getPath: () => '/tmp', getVersion: () => '0.0.0-test', isPackaged: false }, safeStorage: {} }));
vi.mock('@pkg/main/SleepPreventionService', () => ({ acquireChatActivity: vi.fn(), releaseChatActivity: vi.fn() }));
vi.mock('../../../utils/logging', () => ({ default: { perf: { log: vi.fn() } } }));
vi.mock('../../../utils/agentLogger', () => ({ frontendGraphLogger: console }));
vi.mock('../../../services/ModelProviderService', () => ({
  getModelProviderService: () => ({ isInitialized: () => true, getPrimaryProvider: () => 'antigravity' }),
}));
vi.mock('../../../services/AgentExecutionReadiness', async(importOriginal) => ({
  ...await importOriginal<typeof import('../../../services/AgentExecutionReadiness')>(),
  waitForAutomaticAgentExecution: async() => undefined,
}));
vi.mock('../../../app/Providers/AgentJobServiceProvider', () => ({ agentJobProvider: {
  jobs: { markTaskCompletionFirstDelivered: vi.fn(async() => undefined) },
  service: { markTaskCompletionFirstDelivered: vi.fn(async() => undefined) },
  completionAcknowledgements: { acknowledge: vi.fn(async() => undefined), release: vi.fn(async() => undefined) },
  workSleepPrevention: { chatRunStarted: vi.fn(), chatRunEnded: vi.fn() },
} }));
vi.mock('../../../database/models/AgentJobMessagingModel', () => ({ AgentJobMessagingModel: {
  markMessagesDelivered: vi.fn(async() => undefined), pendingMessagesForThread: vi.fn(async() => []),
} }));

const CHANNEL = 'parent-input-test-channel';
const TRIGGER = 'parent-input-test-trigger';
const THREAD_ID = 'parent-input-error-thread';
const PROVIDER_ERROR = 'Provider antigravity is not connected for the selected account';
const entry = { jobId: 'child-job', taskIndex: 0, results: [{ label: 'worker', status: 'completed' as const, output: 'ready', threadId: 'child-thread' }] };

async function turnFixture(execute: (state: any) => Promise<void>) {
  const { BackendGraphWebSocketService } = await import('../../../services/BackendGraphWebSocketService');
  const graphModule = await import('../../../services/GraphRegistry');
  const { GraphRegistry } = graphModule;
  const { parkedAgentRehydrator } = await import('../../../services/ParkedAgentRehydrator');
  const { agentDefinitionService } = await import('../../../services/AgentDefinitionService');
  const { agentJobProvider } = await import('../../../app/Providers/AgentJobServiceProvider');
  const { chatHeartbeatProvider } = await import('../../../app/Providers/ChatHeartbeatServiceProvider');
  const { ChatRunLoopGuard } = await import('../../../services/ChatRunLoopGuard');
  const { ConsumedInputRegistry } = await import('../../../services/ConsumedInputRegistry');
  const { ParentInputWaitRecorder } = await import('../../../services/ParentInputWaitRecorder');
  const threadId = THREAD_ID;
  const state = { messages: [] as any[], metadata: { threadId, options: {}, agent: {} } as Record<string, any> };
  vi.spyOn(graphModule, 'getAgentIdForTrigger').mockResolvedValue('test-agent');
  vi.spyOn(GraphRegistry, 'getOrCreateAgentGraph').mockResolvedValue({ graph: { execute: vi.fn(() => execute(state)) }, state } as any);
  vi.spyOn(parkedAgentRehydrator, 'runningHiddenTask').mockResolvedValue(undefined as never);
  vi.spyOn(parkedAgentRehydrator, 'terminalDelegatedTask').mockResolvedValue(undefined);
  vi.spyOn(parkedAgentRehydrator, 'resolve').mockResolvedValue(null);
  vi.spyOn(agentDefinitionService, 'findBySlug').mockResolvedValue(null);
  vi.spyOn(chatHeartbeatProvider, 'scheduler').mockReturnValue({ activity: vi.fn() } as any);

  const consumedInputs = new ConsumedInputRegistry();
  const durableInboxIds = new Set<string>();
  const service: any = Object.assign(Object.create(BackendGraphWebSocketService.prototype), {
    activeAborts: new Map(),
    activeCompletionConsumptions: new Map(),
    completionWakeFlights: new Map(),
    dispatchedRuns: new Set(),
    readinessWaits: new Map(),
    resumeContexts: new Map(),
    recoveryAbort: new AbortController(),
    consumedInputRegistry: consumedInputs,
    parentInputWaitRecorder: new ParentInputWaitRecorder({ log: vi.fn() }, Date.now, consumedInputs, undefined, { acknowledge: vi.fn(async() => {}) }),
    chatRunLoopGuard: new ChatRunLoopGuard(),
    pendingChatTurns: { markCompleted: vi.fn(async() => undefined) },
    runtimeLeaseService: { runtimeId: 'test-runtime' },
    wsService: { send: vi.fn() },
    agentInbox: {
      flush: vi.fn(async() => 0),
      acknowledgeEntries: vi.fn(async(_target: unknown, ids: string[]) => { ids.forEach(id => durableInboxIds.delete(id)); }),
      render: (items: any[]) => items.map(item => item.envelope.body).join('\n\n'),
    },
    dispatchToAgent: vi.fn().mockResolvedValue('accepted'),
    applySupportSessionCapability: vi.fn(async() => undefined),
    resolveRunLocation: vi.fn(() => 'vm'),
    ensureQuotaWaitPolicy: () => ({ hasActiveWaitRefusal: () => false }),
    getConsumedInputRegistry: () => consumedInputs,
    rearmConversationIdle: vi.fn(),
    appendQueuedHeartbeats: vi.fn(() => []),
    pendingHumanTurnIds: vi.fn(async() => []),
    compactPendingTurnProof: vi.fn(async() => false),
    filterConsumedFollowUpInputs: async(leftovers: any[], completions: any[]) => ({ leftovers, completions }),
  });
  return { service, state, threadId, durableInboxIds, GraphRegistry, agentJobProvider };
}

async function waitForInput(kind: 'completion' | 'agent_inbox' | 'orchestrator', inputId: string, threadId: string) {
  const { ParentInputWaitRecorder } = await import('../../../services/ParentInputWaitRecorder');
  return new ParentInputWaitRecorder({ log: vi.fn() }, () => 1000).deferred({
    kind, threadId, inputId, queuedAtMs: 900, deferredAtMs: 1000,
  });
}

afterEach(async() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  const { clearCompletionInboxes, registerCompletionIdleDispatcher } = await import('../../../services/AgentCompletionInbox');
  clearCompletionInboxes();
  registerCompletionIdleDispatcher(() => undefined);
});

describe('failed parent-input turns', () => {
  it('releases an unseen completion without a follow-up spin and leaves it on exponential backoff', async() => {
    // risk: liveness and data loss — an unconsumed worker result must back off after provider failure.
    vi.useFakeTimers();
    const inbox = await import('../../../services/AgentCompletionInbox');
    const { agentCompletionProvider } = await import('../../../app/Providers/AgentCompletionServiceProvider');
    const { CompletionRequeueBackoff } = await import('../../../app/Services/CompletionRequeueBackoff');
    const { CompletionConsumptionRecorder } = await import('../../../services/CompletionConsumptionRecorder');
    const threadId = THREAD_ID;
    const completion = { ...entry, jobId: `${threadId}-child` };
    inbox.enqueueAgentCompletionQuietly(CHANNEL, threadId, completion);
    const [claimed] = inbox.takeAgentCompletions(CHANNEL, threadId);
    const parentInputWait = await waitForInput('completion', `completion:${completion.jobId}:${completion.taskIndex}`, threadId);
    const lateCompletionSteer = {
      id: 'late-completion-steer', role: 'user', content: 'worker finished', timestamp: Date.now(),
      metadata: { source: 'sub_agent_completion', inputSource: 'system', completionEntries: [claimed], parentInputWait: [parentInputWait] },
    } as any;
    const handoff = vi.spyOn(CompletionConsumptionRecorder.prototype, 'handoff');
    const requeue = vi.spyOn(agentCompletionProvider.inbox, 'requeueAfterFailure');
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const { service, state } = await turnFixture(async currentState => {
      injectSteer(currentState, lateCompletionSteer);
      throw new Error(PROVIDER_ERROR);
    });

    await service.executeReadyTurn(CHANNEL, TRIGGER, '', threadId, undefined, 'test-agent', 'system', {
      source: 'sub_agent_completion', completionEntries: [claimed], renderCompletionEntries: true,
    });

    expect(service.dispatchToAgent).not.toHaveBeenCalled();
    expect(state.messages.some(message => message.metadata?.steerPending === true)).toBe(false);
    expect(state.messages.some(message => message.id === lateCompletionSteer.id)).toBe(false);
    expect(handoff).not.toHaveBeenCalled();
    expect(requeue).toHaveBeenCalledWith(CHANNEL, threadId, claimed);
    expect(requeue.mock.results[0]?.value).toBe(CompletionRequeueBackoff.BASE_DELAY_MS);
    expect(agentCompletionProvider.inbox.isSettledOrQueuedElsewhere(claimed, CHANNEL, threadId)).toBe(true);
    expect(inbox.takeAgentCompletions(CHANNEL, threadId)).toEqual([]);
    expect(service.agentInbox.flush).not.toHaveBeenCalled();
  });

  it('does not re-flush an errored agent-inbox input and leaves its durable row unacknowledged', async() => {
    // risk: data loss and hot retry — the failed message stays durable but is not synchronously replayed.
    const { service, state, threadId, durableInboxIds } = await turnFixture(async() => { throw new Error(PROVIDER_ERROR) });
    durableInboxIds.add('inbox-42');
    const parentInputWait = await waitForInput('agent_inbox', 'inbox-42', threadId);
    vi.spyOn(console, 'error').mockImplementation(() => undefined);

    await service.executeReadyTurn(CHANNEL, TRIGGER, 'peer status', threadId, undefined, 'test-agent', 'system', {
      source: 'agent_inbox', inboxMessageIds: ['inbox-42'], parentInputWait: [parentInputWait],
    });

    expect(service.dispatchToAgent).not.toHaveBeenCalled();
    expect(state.messages.some(message => message.metadata?.steerPending === true)).toBe(false);
    expect(service.agentInbox.flush).not.toHaveBeenCalled();
    expect(service.agentInbox.acknowledgeEntries).not.toHaveBeenCalled();
    expect(durableInboxIds.has('inbox-42')).toBe(true);
  });

  it.each(['turn_continuation', 'orchestrator_job_message'] as const)(
    'does not redeliver pending orchestrator rows after an errored %s turn', async source => {
      // risk: liveness and data loss — the durable job-message row survives without an immediate retry.
      const { service, state, threadId } = await turnFixture(async() => { throw new Error(PROVIDER_ERROR) });
      const { AgentJobMessagingModel } = await import('../../../database/models/AgentJobMessagingModel');
      const pending = vi.mocked(AgentJobMessagingModel.pendingMessagesForThread);
      pending.mockClear();
      pending.mockResolvedValue([{ id: 'job-message-7', message: 'manager update' }] as any);
      const parentInputWait = await waitForInput('orchestrator', 'job-message-7', threadId);
      vi.spyOn(console, 'error').mockImplementation(() => undefined);

      await service.executeReadyTurn(CHANNEL, TRIGGER, 'manager update', threadId, undefined, 'test-agent', 'system', {
        source, jobMessageIds: ['job-message-7'], parentInputWait: [parentInputWait],
      });

      expect(service.dispatchToAgent).not.toHaveBeenCalled();
      expect(state.messages.some(message => message.metadata?.steerPending === true)).toBe(false);
      expect(pending).not.toHaveBeenCalled();
      expect(AgentJobMessagingModel.markMessagesDelivered).not.toHaveBeenCalled();
    },
  );
});

describe('successful unseen parent inputs', () => {
  it.each([
    { kind: 'completion' as const, source: 'sub_agent_completion', message: '' },
    { kind: 'agent_inbox' as const, source: 'agent_inbox', message: 'peer status' },
  ])('dispatches exactly one follow-up for an unseen $kind input', async({ kind, source, message }) => {
    // risk: liveness — successful turns must retain the existing single-follow-up behavior.
    const inputId = kind === 'completion' ? `completion:${entry.jobId}:0` : 'inbox-success';
    const parentInputWait = await waitForInput(kind, inputId, THREAD_ID);
    const completionEntries = kind === 'completion' ? [entry] : undefined;
    const followupMessage = {
      id: `late-${kind}`,
      role: 'user',
      content: message,
      timestamp: Date.now(),
      metadata: {
        source,
        inputSource: 'system',
        parentInputWait: [parentInputWait],
        ...(completionEntries ? { completionEntries } : {}),
      },
    } as any;
    const { service, threadId } = await turnFixture(async currentState => {
      injectSteer(currentState, followupMessage);
    });

    await service.executeReadyTurn(CHANNEL, TRIGGER, 'complete the current work', threadId);

    expect(service.dispatchToAgent).toHaveBeenCalledTimes(1);
    expect(service.dispatchToAgent.mock.calls[0]?.[7]).toMatchObject({ parentInputWait: [parentInputWait] });
  });
});
