const crypto = require('crypto');
const express = require('express');
const { spawn } = require('child_process');
const path = require('path');

require('dotenv').config({ path: path.join(__dirname, '..', '..', '.env') });

const app = express();
app.use(express.json({ limit: '1mb' }));

const DOCKER_DIR = path.join(__dirname, '..', '..');
const API_USERNAME = process.env.API_USERNAME;
const API_PASSWORD = process.env.API_PASSWORD;

// Auth middleware — accepts Basic <base64> or plain username:password
app.use((req, res, next) => {
  const auth = req.headers.authorization;
  if (!auth) {
    res.setHeader('WWW-Authenticate', 'Basic realm="picoclaw"');
    return res.status(401).json({ error: 'Unauthorized' });
  }

  let username, password;
  if (auth.startsWith('Basic ')) {
    const decoded = Buffer.from(auth.slice(6), 'base64').toString();
    const colon = decoded.indexOf(':');
    username = decoded.slice(0, colon);
    password = decoded.slice(colon + 1);
  } else {
    const colon = auth.indexOf(':');
    username = auth.slice(0, colon);
    password = auth.slice(colon + 1);
  }

  if (username !== API_USERNAME || password !== API_PASSWORD) {
    return res.status(401).json({ error: 'Invalid credentials' });
  }
  next();
});

/**
 * POST /picoclaw/run
 * Body: { "prompt": "your prompt text here" }
 * Prepends the docker compose picoclaw-agent command and streams output back.
 */
app.post('/picoclaw/run', (req, res) => {
  const { prompt } = req.body;

  if (!prompt || typeof prompt !== 'string' || !prompt.trim()) {
    return res.status(400).json({ error: '"prompt" is required' });
  }

  res.setHeader('Content-Type', 'text/plain; charset=utf-8');
  res.setHeader('Transfer-Encoding', 'chunked');
  res.setHeader('X-Content-Type-Options', 'nosniff');

  const proc = spawn(
    'docker',
    ['compose', '--env-file', '.env', '--profile', 'gateway', 'run', '--rm', 'picoclaw-agent', '-m', prompt.trim()],
    {
      cwd: DOCKER_DIR,
      env: { ...process.env },
    }
  );

  proc.stdout.on('data', (data) => res.write(data));
  proc.stderr.on('data', (data) => res.write(data));

  proc.on('close', (code) => {
    res.end(`\n[exit code: ${code}]`);
  });

  proc.on('error', (err) => {
    if (!res.headersSent) {
      res.status(500).json({ error: err.message });
    } else {
      res.end(`\n[error: ${err.message}]`);
    }
  });
});

// ─── Interactive sessions ─────────────────────────────────────────────────────

/**
 * In-memory session store. Each session wraps a persistent picoclaw-agent
 * child process that keeps running until explicitly closed or it times out.
 *
 * Session shape:
 *   id           – UUID
 *   proc         – ChildProcess
 *   clients      – Set of SSE res objects currently connected
 *   alive        – false once the process has exited
 *   lastActivity – epoch ms, updated on every send / output chunk
 */
const interactiveSessions = new Map();

// Evict sessions idle for more than 30 minutes.
const SESSION_IDLE_MS = 30 * 60 * 1000;
setInterval(() => {
  const now = Date.now();
  for (const [id, session] of interactiveSessions) {
    if (now - session.lastActivity > SESSION_IDLE_MS) {
      session.proc.kill('SIGTERM');
      interactiveSessions.delete(id);
    }
  }
}, 5 * 60 * 1000);

/**
 * POST /picoclaw/run/interactive
 *
 * Starts a new persistent picoclaw-agent session.
 * Returns:
 *   { sessionId, streamUrl, sendUrl, closeUrl }
 */
app.post('/picoclaw/run/interactive', (_req, res) => {
  const sessionId = crypto.randomUUID();

  // -T disables pseudo-TTY so stdin/stdout are plain pipes.
  const proc = spawn(
    'docker',
    ['compose', '--env-file', '.env', '--profile', 'gateway', 'run', '--rm', '-T', 'picoclaw-agent'],
    {
      cwd: DOCKER_DIR,
      env: { ...process.env },
      stdio: ['pipe', 'pipe', 'pipe'],
    }
  );

  const session = {
    id: sessionId,
    proc,
    clients: new Set(),
    alive: true,
    lastActivity: Date.now(),
  };

  interactiveSessions.set(sessionId, session);

  // Broadcast an SSE event to every connected stream client.
  const broadcast = (event, data) => {
    session.lastActivity = Date.now();
    const line = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    for (const client of session.clients) {
      client.write(line);
    }
  };

  proc.stdout.on('data', (chunk) => broadcast('output', { text: chunk.toString() }));
  proc.stderr.on('data', (chunk) => broadcast('output', { text: chunk.toString() }));

  proc.on('close', (code) => {
    session.alive = false;
    broadcast('close', { exitCode: code });
    // Keep the session entry briefly so late-arriving stream clients get the close event.
    setTimeout(() => interactiveSessions.delete(sessionId), 10_000);
  });

  proc.on('error', (err) => {
    session.alive = false;
    broadcast('error', { message: err.message });
    interactiveSessions.delete(sessionId);
  });

  res.json({
    sessionId,
    streamUrl: `/picoclaw/run/interactive/${sessionId}/stream`,
    sendUrl:   `/picoclaw/run/interactive/${sessionId}/send`,
    closeUrl:  `/picoclaw/run/interactive/${sessionId}`,
  });
});

/**
 * GET /picoclaw/run/interactive/:sessionId/stream
 *
 * Server-Sent Events stream. Delivers real-time output from the agent.
 *
 * Event types:
 *   output  { text: string }    — stdout / stderr chunk
 *   close   { exitCode: number } — process exited
 *   error   { message: string }  — process spawn error
 */
app.get('/picoclaw/run/interactive/:sessionId/stream', (req, res) => {
  const session = interactiveSessions.get(req.params.sessionId);
  if (!session) return res.status(404).json({ error: 'Session not found' });

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  session.clients.add(res);

  // Keepalive comment so proxies don't time out the connection.
  const ping = setInterval(() => {
    if (res.writableEnded) return clearInterval(ping);
    res.write(': ping\n\n');
  }, 20_000);

  req.on('close', () => {
    clearInterval(ping);
    session.clients.delete(res);
  });
});

/**
 * POST /picoclaw/run/interactive/:sessionId/send
 * Body: { "message": "your message" }
 *
 * Delivers a message to the agent's stdin (equivalent to typing in the terminal).
 * Output streams back via the SSE stream.
 */
app.post('/picoclaw/run/interactive/:sessionId/send', (req, res) => {
  const session = interactiveSessions.get(req.params.sessionId);
  if (!session) return res.status(404).json({ error: 'Session not found' });
  if (!session.alive) return res.status(409).json({ error: 'Session has ended' });

  const { message } = req.body;
  if (!message || typeof message !== 'string' || !message.trim()) {
    return res.status(400).json({ error: '"message" is required' });
  }

  session.lastActivity = Date.now();
  session.proc.stdin.write(message.trim() + '\n');
  res.json({ ok: true });
});

/**
 * DELETE /picoclaw/run/interactive/:sessionId
 *
 * Terminates the agent process and removes the session.
 */
app.delete('/picoclaw/run/interactive/:sessionId', (req, res) => {
  const session = interactiveSessions.get(req.params.sessionId);
  if (!session) return res.status(404).json({ error: 'Session not found' });

  session.proc.kill('SIGTERM');
  interactiveSessions.delete(req.params.sessionId);
  res.json({ ok: true });
});

// ─────────────────────────────────────────────────────────────────────────────

const PORT = process.env.PORT || 3100;
app.listen(PORT, () => {
  console.log(`Picoclaw server listening on http://localhost:${PORT}`);
});
