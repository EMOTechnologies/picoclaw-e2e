'use strict';

/**
 * Playwright MCP HTTP server for picoclaw browser skill.
 *
 * Uses only playwright's public export paths (no internal path hacking).
 * picoclaw connects to this server at http://playwright-mcp:3000/mcp.
 *
 * Environment variables (all optional):
 *   MCP_PORT     Port (default: 3000)
 *   MCP_HOST     Bind address (default: 0.0.0.0)
 *   MCP_BROWSER  Browser: chromium|chrome|firefox|webkit (default: chromium)
 */

const { program: programInstance } = require('playwright-core/lib/utilsBundle');
const { decorateCommand } = require('playwright/lib/mcp/program');
const packageJSON = require('playwright/package.json');

const port = process.env.MCP_PORT || '3000';
const host = process.env.MCP_HOST || '0.0.0.0';
const browser = process.env.MCP_BROWSER || 'chromium';

const Command = programInstance.constructor;
const cmd = new Command('playwright-mcp');
decorateCommand(cmd, packageJSON.version);

cmd.parseAsync([
  'node', 'mcp-server.js',
  '--port', port,
  '--host', host,
  '--browser', browser,
  '--headless',
  '--no-sandbox',
  '--allowed-hosts', '*',
  '--shared-browser-context',
]).catch((err) => {
  console.error('Failed to start Playwright MCP server:', err);
  process.exit(1);
});
