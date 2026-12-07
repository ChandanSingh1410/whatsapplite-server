const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('WhatsApp Lite Signaling Server is running');
});

const wss = new WebSocket.Server({ server });
const users = new Map();

wss.on('connection', (ws, req) => {
  const userId = new URL(req.url, 'http://localhost').searchParams.get('user');
  if (userId) {
    users.set(userId, ws);
    console.log(`Connected: ${userId}`);
  }

  ws.on('message', (msg) => {
    try {
      const data = JSON.parse(msg);
      data.from = userId;
      const target = users.get(data.to);
      if (target && target.readyState === WebSocket.OPEN) {
        target.send(JSON.stringify(data));
      }
    } catch (e) {}
  });

  ws.on('close', () => {
    if (users.get(userId) === ws) users.delete(userId);
  });
});

server.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
});
