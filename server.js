const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;

// In-memory user directory: phone (last 10 digits) -> { phone, name }
// (For production, persist this in MongoDB/PostgreSQL)
const registeredUsers = new Map();
const onlineSockets = new Map();

function normalizePhone(raw) {
  return String(raw || '').replace(/\D/g, '').slice(-10);
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    return res.end();
  }

  // 1. Register user after OTP verification
  if (req.method === 'POST' && req.url === '/register') {
    let body = '';
    req.on('data', chunk => (body += chunk));
    req.on('end', () => {
      try {
        const { phone, name } = JSON.parse(body);
        const cleanPhone = normalizePhone(phone);
        if (cleanPhone.length === 10 && name) {
          registeredUsers.set(cleanPhone, { phone: cleanPhone, name: name.trim() });
          console.log(`Registered: ${name} (${cleanPhone})`);
          res.writeHead(200, { 'Content-Type': 'application/json' });
          return res.end(JSON.stringify({ ok: true, phone: cleanPhone }));
        }
      } catch (e) {}
      res.writeHead(400);
      res.end(JSON.stringify({ ok: false }));
    });
    return;
  }

  // 2. Match phonebook contacts against registered users
  if (req.method === 'POST' && req.url === '/sync-contacts') {
    let body = '';
    req.on('data', chunk => (body += chunk));
    req.on('end', () => {
      try {
        const { myPhone, contacts } = JSON.parse(body);
        const myClean = normalizePhone(myPhone);
        const matched = [];
        const seen = new Set();

        for (const num of contacts || []) {
          const clean = normalizePhone(num);
          if (clean.length === 10 && clean !== myClean && !seen.has(clean)) {
            seen.add(clean);
            if (registeredUsers.has(clean)) {
              matched.push(registeredUsers.get(clean));
            }
          }
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ users: matched }));
      } catch (e) {}
      res.writeHead(400);
      res.end(JSON.stringify({ users: [] }));
    });
    return;
  }

  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('WhatsApp Lite Server Running');
});

// 3. Real-time Chat & WebRTC Call Signaling
const wss = new WebSocket.Server({ server });

wss.on('connection', (ws, req) => {
  const userPhone = normalizePhone(new URL(req.url, 'http://localhost').searchParams.get('user'));
  if (userPhone) {
    onlineSockets.set(userPhone, ws);
    console.log(`Online: ${userPhone}`);
  }

  ws.on('message', (msg) => {
    try {
      const data = JSON.parse(msg);
      data.from = userPhone;
      const target = onlineSockets.get(normalizePhone(data.to));
      if (target && target.readyState === WebSocket.OPEN) {
        target.send(JSON.stringify(data));
      }
    } catch (e) {}
  });

  ws.on('close', () => {
    if (onlineSockets.get(userPhone) === ws) onlineSockets.delete(userPhone);
  });
});

server.listen(PORT, () => console.log(`Listening on ${PORT}`));
