'use strict';

const http = require('http');
const net = require('net');
const dns = require('dns');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const UUID = (process.env.UUID || 'f6cfa36a-90e3-402d-ad85-d617e5dc6acb').toLowerCase();
const WS_PATH = process.env.WS_PATH || '/ws';

function uuidToBytes(uuid) {
  const hex = uuid.replace(/-/g, '');
  if (!/^[0-9a-f]{32}$/.test(hex)) throw new Error('bad uuid');
  return Buffer.from(hex, 'hex');
}

const UUID_BYTES = uuidToBytes(UUID);

function nodeLink(host, remark) {
  const params = new URLSearchParams({
    encryption: 'none',
    security: 'tls',
    type: 'ws',
    host,
    path: WS_PATH,
    sni: host,
  });
  return `vless://${UUID}@${host}:443?${params.toString()}#${encodeURIComponent(remark)}`;
}

function subscriptionText() {
  const us = (process.env.US_HOST || '').trim();
  const sg = (process.env.SG_HOST || '').trim();
  const self = (process.env.PUBLIC_HOST || '').trim();
  const lines = [];
  if (us) lines.push(nodeLink(us, '美国加利福尼亚机房'));
  if (sg) lines.push(nodeLink(sg, '新加坡机房'));
  if (!lines.length && self) lines.push(nodeLink(self, process.env.NODE_REMARK || '节点'));
  return lines.join('\n');
}

function parseHeader(buf) {
  if (buf.length < 18) return null;
  if (buf[0] !== 0) return { error: 'version' };
  if (!buf.subarray(1, 17).equals(UUID_BYTES)) return { error: 'uuid' };
  const addonLen = buf[17];
  let offset = 18 + addonLen;
  if (buf.length < offset + 4) return null;
  const command = buf[offset];
  offset += 1;
  const port = buf.readUInt16BE(offset);
  offset += 2;
  const atyp = buf[offset];
  offset += 1;
  let host;
  if (atyp === 1) {
    if (buf.length < offset + 4) return null;
    host = Array.from(buf.subarray(offset, offset + 4)).join('.');
    offset += 4;
  } else if (atyp === 2) {
    if (buf.length < offset + 1) return null;
    const len = buf[offset];
    offset += 1;
    if (buf.length < offset + len) return null;
    host = buf.subarray(offset, offset + len).toString('utf8');
    offset += len;
  } else if (atyp === 3) {
    if (buf.length < offset + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(offset + i).toString(16));
    host = parts.join(':');
    offset += 16;
  } else {
    return { error: 'atyp' };
  }
  return { command, port, host, offset };
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url || '/', 'http://localhost');
  if (req.method === 'GET' && url.pathname === '/') {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('ok');
    return;
  }
  if (req.method === 'GET' && url.pathname === '/sub') {
    const body = Buffer.from(subscriptionText(), 'utf8').toString('base64');
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end(body);
    return;
  }
  res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('not found');
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url || '/', 'http://localhost');
  if (url.pathname !== WS_PATH) {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit('connection', ws, req);
  });
});

wss.on('connection', (ws) => {
  let remote = null;
  let headerDone = false;
  let pending = Buffer.alloc(0);
  let closed = false;

  const closeAll = () => {
    if (closed) return;
    closed = true;
    try { ws.close(); } catch {}
    if (remote) remote.destroy();
  };

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!headerDone) {
      pending = Buffer.concat([pending, chunk]);
      const parsed = parseHeader(pending);
      if (!parsed) return;
      if (parsed.error) {
        closeAll();
        return;
      }
      if (parsed.command !== 1) {
        closeAll();
        return;
      }
      headerDone = true;
      const payload = pending.subarray(parsed.offset);
      pending = Buffer.alloc(0);
      remote = net.connect({ host: parsed.host, port: parsed.port });
      remote.setNoDelay(true);
      let responded = false;
      const sendResponse = () => {
        if (responded || ws.readyState !== ws.OPEN) return;
        responded = true;
        ws.send(Buffer.from([0, 0]));
      };
      remote.on('connect', () => {
        sendResponse();
        if (payload.length) remote.write(payload);
      });
      remote.on('data', (buf) => {
        sendResponse();
        if (ws.readyState === ws.OPEN) ws.send(buf);
      });
      remote.on('end', closeAll);
      remote.on('error', closeAll);
      remote.on('close', closeAll);
      return;
    }
    if (remote && !remote.destroyed) remote.write(chunk);
  });

  ws.on('close', closeAll);
  ws.on('error', closeAll);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`listening on ${PORT}`);
});
