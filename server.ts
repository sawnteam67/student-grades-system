import { spawn, spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import express from 'express';
import type { Request, Response } from 'express';
import type { PythonSessionState, TranscriptLine } from './src/types.ts';
import {
  appendChunkToTranscript,
  buildStateFromOutput,
  isPromptLine,
} from './src/lib/parsePythonOutput.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT || 3000);
const SCRIPT_PATH = path.resolve(__dirname, 'python', 'student_grade_calculator.py');
const PYTHON_STEP_TIMEOUT_MS = 5000;
const MAX_INPUT_LENGTH = 64;
const MAX_HISTORY_LENGTH = 500;

function detectPythonBinary(): string | null {
  const candidates = ['/usr/bin/python3', '/usr/local/bin/python3', 'python3', 'python'];
  for (const bin of candidates) {
    try {
      const check = spawnSync(bin, ['--version'], {
        stdio: 'ignore',
        timeout: 2000,
        shell: false,
      });
      if (check.status === 0) {
        return bin;
      }
    } catch {
      // Try next candidate.
    }
  }
  return null;
}

const PYTHON_BIN = detectPythonBinary();

function sanitizeLine(raw: string): string {
  return raw.replace(/[\r\n\0]/g, '').trim().slice(0, MAX_INPUT_LENGTH);
}

/**
 * Statelessly runs the standalone Python script with the provided raw input sequence.
 * Never depends on in-memory server sessions, never leaks processes, and survives restarts.
 */
function executePythonReplay(
  rawInputs: string[],
  sessionId?: string,
): Promise<PythonSessionState> {
  if (!PYTHON_BIN) {
    return Promise.reject(Object.assign(new Error('PYTHON_UNAVAILABLE'), { code: 'ENOENT' }));
  }

  const safeInputs = rawInputs.slice(0, MAX_HISTORY_LENGTH).map(sanitizeLine);
  const effectiveSessionId = sessionId && sessionId.trim() ? sessionId : randomUUID();

  return new Promise((resolve, reject) => {
    const proc = spawn(PYTHON_BIN, ['-u', SCRIPT_PATH], {
      env: {
        ...process.env,
        PYTHONIOENCODING: 'utf-8',
        PYTHONUNBUFFERED: '1',
      },
      stdio: ['pipe', 'pipe', 'pipe'],
      shell: false,
    });

    let rawOutput = '';
    let pendingChunk = '';
    let closed = false;
    let settled = false;
    let waiter: (() => void) | null = null;
    const transcript: TranscriptLine[] = [];

    const finishKill = () => {
      if (!closed) {
        closed = true;
        try {
          proc.kill('SIGKILL');
        } catch {
          // Process already exited.
        }
      }
    };

    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      finishKill();
      reject(err);
    };

    const waitReady = (): Promise<void> =>
      new Promise((resWait, rejWait) => {
        const isReady = () => {
          if (closed) return true;
          const lines = pendingChunk
            .split(/\r?\n/)
            .map((l) => l.trim())
            .filter((l) => l.length > 0);
          if (lines.length === 0) return false;
          return isPromptLine(lines[lines.length - 1]);
        };

        if (isReady()) {
          resWait();
          return;
        }

        const timer = setTimeout(() => {
          waiter = null;
          rejWait(new Error('انتهت مهلة انتظار استجابة البرنامج.'));
        }, PYTHON_STEP_TIMEOUT_MS);

        waiter = () => {
          if (isReady()) {
            clearTimeout(timer);
            waiter = null;
            resWait();
          }
        };
      });

    proc.stdout.setEncoding('utf8');
    proc.stdout.on('data', (chunk: string) => {
      rawOutput += chunk;
      pendingChunk += chunk;
      waiter?.();
    });

    proc.stderr.setEncoding('utf8');
    proc.stderr.on('data', (chunk: string) => {
      rawOutput += chunk;
      pendingChunk += chunk;
      waiter?.();
    });

    proc.on('close', () => {
      closed = true;
      waiter?.();
    });

    proc.on('error', (err) => {
      closed = true;
      fail(err);
    });

    proc.stdin.on('error', () => {
      // Ignore EPIPE when Python exits right after finishing.
    });

    (async () => {
      try {
        await waitReady();
        appendChunkToTranscript(transcript, pendingChunk);
        pendingChunk = '';

        let lastStepLines: string[] = [];
        let lastStepResultCountBefore = 0;

        for (let i = 0; i < safeInputs.length; i++) {
          if (closed) break;
          const isLast = i === safeInputs.length - 1;
          const lineValue = safeInputs[i];

          if (isLast) {
            const beforeState = buildStateFromOutput(
              effectiveSessionId,
              rawOutput,
              transcript,
              closed,
              null,
              null,
              false,
              safeInputs.slice(0, i),
            );
            lastStepResultCountBefore = beforeState.students.length;
          }

          transcript.push({ kind: 'input', text: lineValue || '(إدخال فارغ)' });
          pendingChunk = '';
          proc.stdin.write(`${lineValue}\n`, 'utf8');
          await waitReady();

          if (isLast) {
            lastStepLines = pendingChunk
              .split(/\r?\n/)
              .map((line) => line.trim())
              .filter((line) => line.length > 0);
          }

          appendChunkToTranscript(transcript, pendingChunk);
          pendingChunk = '';
        }

        const wasClosedByPython = closed;
        const lastError =
          safeInputs.length > 0
            ? (lastStepLines.find((line) => line.startsWith('خطأ في الإدخال:')) ?? null)
            : null;

        const state = buildStateFromOutput(
          effectiveSessionId,
          rawOutput,
          transcript,
          wasClosedByPython,
          lastError,
          null,
          safeInputs.length > 0 && lastError === null,
          safeInputs,
        );

        if (safeInputs.length > 0 && state.students.length > lastStepResultCountBefore) {
          state.lastResult = state.students[state.students.length - 1];
        }

        if (!settled) {
          settled = true;
          finishKill();
          resolve(state);
        }
      } catch (err) {
        fail(err instanceof Error ? err : new Error('حدث خطأ أثناء تنفيذ البرنامج.'));
      }
    })();
  });
}

function sendPythonError(res: Response, err: unknown, fallbackMessage: string): void {
  const errObj = err as { code?: string; message?: string } | null;
  if (
    errObj?.code === 'ENOENT' ||
    errObj?.message === 'PYTHON_UNAVAILABLE' ||
    (typeof errObj?.message === 'string' && errObj.message.includes('ENOENT'))
  ) {
    res.status(503).json({ pythonUnavailable: true, error: 'PYTHON_UNAVAILABLE' });
    return;
  }
  res.status(500).json({
    error: err instanceof Error ? err.message : fallbackMessage,
  });
}

async function startServer() {
  const app = express();
  app.use(express.json({ limit: '128kb' }));

  app.get('/api/health', (_req: Request, res: Response) => {
    res.json({
      ok: true,
      scriptExists: fs.existsSync(SCRIPT_PATH),
      pythonAvailable: PYTHON_BIN !== null,
    });
  });

  // Returns the exact standalone Python file content.
  app.get('/api/source', (_req: Request, res: Response) => {
    try {
      const code = fs.readFileSync(SCRIPT_PATH, 'utf8');
      const lineCount = code.split(/\r?\n/).length;
      res.json({
        filename: 'student_grade_calculator.py',
        path: 'python/student_grade_calculator.py',
        code,
        lineCount,
      });
    } catch {
      res.status(500).json({ error: 'تعذر قراءة ملف Python البرمجي.' });
    }
  });

  app.post('/api/session/start', async (_req: Request, res: Response) => {
    if (!PYTHON_BIN) {
      res.status(503).json({ pythonUnavailable: true, error: 'PYTHON_UNAVAILABLE' });
      return;
    }
    try {
      const state = await executePythonReplay([]);
      res.json(state);
    } catch (err) {
      sendPythonError(res, err, 'تعذر بدء جلسة جديدة.');
    }
  });

  app.post('/api/session/input', async (req: Request, res: Response) => {
    if (!PYTHON_BIN) {
      res.status(503).json({ pythonUnavailable: true, error: 'PYTHON_UNAVAILABLE' });
      return;
    }

    const { sessionId, value, history } = req.body as {
      sessionId?: unknown;
      value?: unknown;
      history?: unknown;
    };

    if (typeof value !== 'string') {
      res.status(400).json({ error: 'المدخل غير صالح.' });
      return;
    }

    const safeHistory = Array.isArray(history)
      ? history.filter((item): item is string => typeof item === 'string')
      : [];

    if (safeHistory.length >= MAX_HISTORY_LENGTH) {
      res.status(400).json({ error: 'تم الوصول إلى الحد الأقصى لعدد المدخلات في الجلسة.' });
      return;
    }

    try {
      const state = await executePythonReplay(
        [...safeHistory, value],
        typeof sessionId === 'string' ? sessionId : undefined,
      );
      res.json(state);
    } catch (err) {
      sendPythonError(res, err, 'حدث خطأ أثناء معالجة المدخل.');
    }
  });

  app.post('/api/session/reset', async (_req: Request, res: Response) => {
    if (!PYTHON_BIN) {
      res.status(503).json({ pythonUnavailable: true, error: 'PYTHON_UNAVAILABLE' });
      return;
    }
    try {
      const state = await executePythonReplay([]);
      res.json(state);
    } catch (err) {
      sendPythonError(res, err, 'تعذر إعادة تشغيل الجلسة.');
    }
  });

  app.post('/api/run-demo', async (req: Request, res: Response) => {
    if (!PYTHON_BIN) {
      res.status(503).json({ pythonUnavailable: true, error: 'PYTHON_UNAVAILABLE' });
      return;
    }
    const { mode } = req.body as { mode?: unknown };
    const inputs =
      mode === 'validation'
        ? ['abc', '0', '3', '115', '-5', '88', '60', '51.5']
        : ['5', '96', '82.5', '60', '45', '74'];

    try {
      const state = await executePythonReplay(inputs);
      res.json(state);
    } catch (err) {
      sendPythonError(res, err, 'تعذر تشغيل المثال.');
    }
  });

  app.get('/favicon.ico', (_req: Request, res: Response) => {
    res.status(204).end();
  });

  app.use((err: unknown, _req: Request, res: Response, next: (e?: unknown) => void) => {
    if (err instanceof SyntaxError && 'body' in err) {
      res.status(400).json({ error: 'بيانات الطلب غير صالحة.' });
      return;
    }
    next(err);
  });

  const isProd = process.env.NODE_ENV === 'production';
  const distPath = path.resolve(__dirname, 'dist');
  const hasDist = fs.existsSync(path.join(distPath, 'index.html'));

  if (!isProd || !hasDist) {
    const { createServer } = await import('vite');
    const vite = await createServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    app.use(express.static(distPath));
    app.use((_req: Request, res: Response) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`Server running on http://0.0.0.0:${PORT} (python: ${PYTHON_BIN ?? 'browser-pyodide-fallback'}, dist: ${hasDist})`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
