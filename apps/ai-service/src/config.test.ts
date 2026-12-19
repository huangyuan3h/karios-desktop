import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { app } from './app.js';
import { configPath, loadConfigStore, saveConfigStore } from './config.js';

async function makeTempDir(): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'karios-ai-service-'));
  return dir;
}

describe('ai-service runtime config', () => {
  let dir: string;

  beforeEach(async () => {
    dir = await makeTempDir();
    process.env.KARIOS_APP_DATA_DIR = dir;
  });

  afterEach(async () => {
    delete process.env.KARIOS_APP_DATA_DIR;
    await fs.rm(dir, { recursive: true, force: true }).catch(() => undefined);
  });

  it('loadRuntimeConfig returns null when missing', async () => {
    const cfg = await loadConfigStore();
    expect(cfg).toBeNull();
  });

  it('saveConfigStore round-trips and uses expected path', async () => {
    await saveConfigStore({
      version: 2,
      activeProfileId: 'p1',
      profiles: [
        {
          id: 'p1',
          name: 'Default',
          provider: 'openai',
          modelId: 'gpt-5.2',
          openai: { apiKey: 'sk-test-123456' },
        },
      ],
    });

    const p = configPath();
    expect(p).toBe(path.join(dir, 'ai-service.config.json'));

    const cfg = await loadConfigStore();
    expect(cfg?.version).toBe(2);
    expect(cfg?.activeProfileId).toBe('p1');
    expect(cfg?.profiles[0]?.provider).toBe('openai');
    expect(cfg?.profiles[0]?.modelId).toBe('gpt-5.2');
    expect(cfg?.profiles[0]?.openai?.apiKey).toBe('sk-test-123456');
  });

  it('migrates legacy v1 config file to v2 on load', async () => {
    const p = configPath();
    await fs.mkdir(path.dirname(p), { recursive: true });
    await fs.writeFile(
      p,
      JSON.stringify({
        provider: 'openai',
        modelId: 'gpt-5.2',
        openai: { apiKey: 'sk-test-aaaa1111' },
      }),
      'utf8',
    );

    const cfg = await loadConfigStore();
    expect(cfg?.version).toBe(2);
    expect(cfg?.activeProfileId).toBe('default');
    expect(cfg?.profiles[0]?.provider).toBe('openai');
    expect(cfg?.profiles[0]?.modelId).toBe('gpt-5.2');
    expect(cfg?.profiles[0]?.openai?.apiKey).toBe('sk-test-aaaa1111');
  });
});

describe('ai-service /config routes', () => {
  let dir: string;

  beforeEach(async () => {
    dir = await makeTempDir();
    process.env.KARIOS_APP_DATA_DIR = dir;
  });

  afterEach(async () => {
    delete process.env.KARIOS_APP_DATA_DIR;
    await fs.rm(dir, { recursive: true, force: true }).catch(() => undefined);
  });

  it('POST /config/profiles persists and GET /config returns masked key fields', async () => {
    const key = 'sk-test-abcdef1234';

    const create = await app.request('/config/profiles', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        name: 'OpenAI default',
        provider: 'openai',
        modelId: 'gpt-5.2',
        openai: { apiKey: key },
        setActive: true,
      }),
    });
    expect(create.status).toBe(200);
    const createJson = (await create.json()) as {
      activeProfileId: string | null;
      profiles: Array<{
        id: string;
        provider: string;
        modelId: string;
        openai?: { hasKey: boolean; keyLast4: string | null };
      }>;
    };
    expect(typeof createJson.activeProfileId).toBe('string');
    expect(createJson.profiles.length).toBe(1);
    expect(createJson.profiles[0]?.provider).toBe('openai');
    expect(createJson.profiles[0]?.modelId).toBe('gpt-5.2');
    expect(createJson.profiles[0]?.openai?.hasKey).toBe(true);
    expect(createJson.profiles[0]?.openai?.keyLast4).toBe('1234');
    expect(JSON.stringify(createJson)).not.toContain(key);

    const get = await app.request('/config');
    expect(get.status).toBe(200);
    const getJson = (await get.json()) as {
      source: string;
      activeProfileId: string | null;
      profiles: Array<{
        id: string;
        provider: string;
        modelId: string;
        openai?: { hasKey: boolean; keyLast4: string | null };
      }>;
    };
    expect(getJson.source).toBe('file');
    expect(getJson.activeProfileId).toBe(createJson.activeProfileId);
    expect(getJson.profiles[0]?.openai?.hasKey).toBe(true);
    expect(getJson.profiles[0]?.openai?.keyLast4).toBe('1234');
    expect(JSON.stringify(getJson)).not.toContain(key);
  });

  it('POST /config/profiles rejects invalid body', async () => {
    const resp = await app.request('/config/profiles', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ provider: 'openai' }),
    });
    expect(resp.status).toBe(400);
  });

  it('PUT /config/profiles/:id requires a new key when baseUrl changes', async () => {
    const created = await app.request('/config/profiles', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        name: 'OpenAI custom',
        provider: 'openai',
        modelId: 'gpt-5.2',
        openai: { apiKey: 'sk-old-key-1111', baseUrl: 'https://api.openai.com/v1' },
        setActive: true,
      }),
    });
    expect(created.status).toBe(200);
    const createdJson = (await created.json()) as {
      profiles: Array<{ id: string; openai?: { baseUrl: string | null } }>;
    };
    const id = createdJson.profiles[0]!.id;

    // Same baseUrl: name-only update keeps the stored key.
    const rename = await app.request(`/config/profiles/${id}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ name: 'OpenAI renamed' }),
    });
    expect(rename.status).toBe(200);
    const renameJson = (await rename.json()) as {
      profiles: Array<{
        name: string;
        openai?: { hasKey: boolean; keyLast4: string | null; baseUrl: string | null };
      }>;
    };
    expect(renameJson.profiles[0]?.name).toBe('OpenAI renamed');
    expect(renameJson.profiles[0]?.openai?.hasKey).toBe(true);
    expect(renameJson.profiles[0]?.openai?.keyLast4).toBe('1111');
    expect(renameJson.profiles[0]?.openai?.baseUrl).toBe('https://api.openai.com/v1');

    // Different baseUrl without a new key: rejected, old key/baseUrl intact.
    const exfil = await app.request(`/config/profiles/${id}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ openai: { baseUrl: 'https://evil.example/v1' } }),
    });
    expect(exfil.status).toBe(400);

    const afterReject = await app.request('/config');
    const afterRejectJson = (await afterReject.json()) as {
      profiles: Array<{
        openai?: { hasKey: boolean; keyLast4: string | null; baseUrl: string | null };
      }>;
    };
    expect(afterRejectJson.profiles[0]?.openai?.hasKey).toBe(true);
    expect(afterRejectJson.profiles[0]?.openai?.keyLast4).toBe('1111');
    expect(afterRejectJson.profiles[0]?.openai?.baseUrl).toBe('https://api.openai.com/v1');

    // Different baseUrl with an explicit new key: allowed and stores the new key.
    const rotate = await app.request(`/config/profiles/${id}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        openai: { baseUrl: 'https://new.example/v1', apiKey: 'sk-new-key-2222' },
      }),
    });
    expect(rotate.status).toBe(200);
    const rotateJson = (await rotate.json()) as {
      profiles: Array<{
        openai?: { hasKey: boolean; keyLast4: string | null; baseUrl: string | null };
      }>;
    };
    expect(rotateJson.profiles[0]?.openai?.keyLast4).toBe('2222');
    expect(rotateJson.profiles[0]?.openai?.baseUrl).toBe('https://new.example/v1');
  });

  it('PUT /config/profiles/:id clears an Ollama key when baseUrl changes', async () => {
    const created = await app.request('/config/profiles', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        name: 'Ollama',
        provider: 'ollama',
        modelId: 'llama3',
        ollama: { baseUrl: 'http://127.0.0.1:11434/v1', apiKey: 'ollama-secret-1234' },
      }),
    });
    expect(created.status).toBe(200);
    const createdJson = (await created.json()) as { profiles: Array<{ id: string }> };
    const id = createdJson.profiles[0]!.id;

    const changed = await app.request(`/config/profiles/${id}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ ollama: { baseUrl: 'http://127.0.0.1:11435/v1' } }),
    });
    expect(changed.status).toBe(200);
    const changedJson = (await changed.json()) as {
      profiles: Array<{
        ollama?: { hasKey: boolean; keyLast4: string | null; baseUrl: string | null };
      }>;
    };
    expect(changedJson.profiles[0]?.ollama?.baseUrl).toBe('http://127.0.0.1:11435/v1');
    expect(changedJson.profiles[0]?.ollama?.hasKey).toBe(false);
  });
});
