// SPDX-License-Identifier: GPL-2.0-or-later

import { PGlite } from '@electric-sql/pglite';
import { afterEach, describe, expect, it } from 'vitest';

import { ProviderUsageRecordRepository } from '../../../app/Repositories/ProviderUsageRecordRepository';
import { TokenInsightsRepository } from '../../../app/Repositories/TokenInsightsRepository';
import { PricingCatalog } from '../../../app/Services/ProviderUsage/PricingCatalog';
import { ProviderUsageRowFactory } from '../../../app/Services/ProviderUsage/ProviderUsageRowFactory';
import { ProviderUsageService } from '../../../app/Services/ProviderUsage/ProviderUsageService';
import { UsageRecordCodec } from '../../../app/Services/ProviderUsage/UsageRecordCodec';
import { UsageTokenSplit } from '../../../app/Services/ProviderUsage/UsageTokenSplit';
import { UsageTurnKey } from '../../../app/Services/ProviderUsage/UsageTurnKey';
import { UsageWriteQueue } from '../../../app/Services/ProviderUsage/UsageWriteQueue';
import { AgentTurnFactsRepository } from '../../../database/models/AgentTurnFactsRepository';
import { up as createAgentTranscriptTables } from '../../../database/migrations/0183_agent_transcript_messages';
import { ProviderUsageRecordsMigration } from '../../../database/migrations/0220_provider_usage_records';
import { CreateAgentTurnFactsMigration } from '../../../database/migrations/0221_create_agent_turn_facts';

const NOW = new Date('2027-01-02T15:52:00.000Z');
const databases: PGlite[] = [];

afterEach(async() => {
  await Promise.all(databases.splice(0).map(database => database.close()));
});

// risk: attribution — a graph-backed CLI usage row must join its real turn fact, not show as unattributed.
describe('CliAgent usage-to-turn linking', () => {
  it('links the first graph iteration and stores later iterations without a dedupe collision', async() => {
    const db = new PGlite();
    databases.push(db);
    await db.exec(createAgentTranscriptTables);
    await db.exec(ProviderUsageRecordsMigration.up);
    await CreateAgentTurnFactsMigration.up({ query: (sql: string) => db.query(sql) } as never);

    await db.query(`
      INSERT INTO agent_transcript_messages
        (thread_id, file_identity, source_offset, line_sha256, event_at, event_type, role, raw_event, raw_line)
      VALUES
        ('thread-1', 'fixture', 0, 'start-hash', $1::timestamptz, 'graph_started', NULL, '{"type":"graph_started"}'::jsonb, 'start'),
        ('thread-1', 'fixture', 10, 'prompt-hash', $1::timestamptz, 'message', 'user', '{"type":"message","content":"do work"}'::jsonb, 'prompt'),
        ('thread-1', 'fixture', 20, 'reply-hash', $1::timestamptz, 'message', 'assistant', '{"type":"message","content":"done"}'::jsonb, 'reply'),
        ('thread-1', 'fixture', 30, 'complete-hash', $1::timestamptz, 'graph_completed', NULL,
          '{"type":"graph_completed","runId":"run-1","status":"completed"}'::jsonb, 'complete')
    `, [NOW.toISOString()]);

    const facts = new AgentTurnFactsRepository();
    const { rows: terminalRows } = await db.query<{ id: string }>(
      "SELECT id::text AS id FROM agent_transcript_messages WHERE event_type = 'graph_completed'",
    );
    expect(await facts.recordForRowIds(db as never, [terminalRows[0].id], 'live')).toBe(1);

    const keys = new UsageTurnKey();
    const codec = new UsageRecordCodec(() => NOW);
    const rows = new ProviderUsageRowFactory(new UsageTokenSplit(codec), new PricingCatalog(codec), codec, keys, () => NOW);
    const connection = { select: async(sql: string, params: unknown[] = []) => (await db.query(sql, params)).rows };
    const ledger = new ProviderUsageRecordRepository(connection as never);
    const usage = new ProviderUsageService(
      {} as never,
      ledger,
      rows,
      keys,
      new UsageWriteQueue(),
      {} as never,
      codec,
      {},
      () => NOW,
    );
    const record = {
      model: 'gemini-test', input_tokens: 12, output_tokens: 4,
      thread_id: 'thread-1', cli_session_id: 'agy-session', run_id: 'run-1',
      agent_id: 'agent-1', job_id: 'job-1', task_index: 2,
    };
    expect(await usage.record('antigravity', record)).toBe(true);
    expect(await usage.record('antigravity', record)).toBe(false);
    expect(await usage.record('antigravity', { ...record, run_id: 'run-1:iter:2' })).toBe(true);

    const { rows: keysInDb } = await db.query<{ dedupe_key: string; turn_key: string | null }>(`
      SELECT r.dedupe_key, f.turn_key
        FROM provider_usage_records r
        LEFT JOIN agent_turn_facts f ON f.turn_key = r.dedupe_key
       ORDER BY r.dedupe_key
    `);
    expect(keysInDb).toEqual([
      { dedupe_key: 'graph:thread-1:run-1', turn_key: 'graph:thread-1:run-1' },
      { dedupe_key: 'graph:thread-1:run-1:iter:2', turn_key: null },
    ]);

    const insights = new TokenInsightsRepository(connection as never);
    await expect(insights.emptyTurnTokensByProvider(
      new Date('2027-01-02T00:00:00.000Z'), new Date(NOW.getTime() + 1_000),
    )).resolves.toEqual([
      expect.objectContaining({ providerId: 'antigravity', records: 2, linkedRecords: 1, linkedTokens: 16, linkedUncachedInputTokens: 12 }),
    ]);
  });
});
