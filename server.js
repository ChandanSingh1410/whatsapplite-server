const http = require('http');
const WebSocket = require('ws');
const { MongoClient } = require('mongodb');
const admin = require('firebase-admin');

const PORT = process.env.PORT || 8080;

// Initialize Firebase Admin for FCM Push Notifications
if (process.env.FIREBASE_SERVICE_ACCOUNT) {
  admin.initializeApp({
    credential: admin.credential.cert(JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT))
  });
}

// Initialize MongoDB
let usersCol, queueCol;
async function initDB() {
  if (!process.env.MONGODB_URI) {
    console.warn('MONGODB_URI missing - running without persistent DB');
    return;
  }
  const client = new MongoClient(process.env.MONGODB_URI);
  await client.connect();
  const db = client.db('whatsapplite');
  usersCol = db.collection('users');
  queueCol = db.collection('offline_queue');
  await usersCol.createIndex({ phone: 1 }, { unique: true });
  await queueCol.createIndex({ to: 1, createdAt: 1 });
  console.log('Connected to MongoDB');
}
initDB().catch(console.error);

const onlineSockets = new Map();
const normalizePhone = (raw) => String(raw || '').replace(/\D/g, '').slice(-10);

async function sendPushNotification(fcmToken, title, body, dataPayload) {
  if (!fcmToken || !admin.apps.length) return;
  try {
    await admin.messaging().send({
      token: fcmToken,
      notification: { title, body },
      data: dataPayload,
      android: { priority: 'high' }
    });
  } catch (err) {
    console.error('FCM error:', err.message);
  }
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }

  let body = '';
  req.on('data', chunk => (body += chunk));
  req.on('end', async () => {
    try {
      const data = body ? JSON.parse(body) : {};

      // 1. Register user + save FCM push token
      if (req.method === 'POST' && req.url === '/register') {
        const phone = normalizePhone(data.phone);
        if (phone.length === 10 && data.name && usersCol) {
          await usersCol.updateOne(
            { phone },
            { $set: { phone, name: data.name.trim(), fcmToken: data.fcmToken || '' } },
            { upsert: true }
          );
          res.writeHead(200, { 'Content-Type': 'application/json' });
          return res.end(JSON.stringify({ ok: true, phone }));
        }
      }

      // 2. Update FCM token on app launch
      if (req.method === 'POST' && req.url === '/update-token') {
        const phone = normalizePhone(data.phone);
        if (phone && data.fcmToken && usersCol) {
          await usersCol.updateOne({ phone }, { $set: { fcmToken: data.fcmToken } });
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ ok: true }));
      }

      // 3. Sync phonebook contacts against MongoDB users
      if (req.method === 'POST' && req.url === '/sync-contacts') {
        const myClean = normalizePhone(data.myPhone);
        const cleanList = [...new Set((data.contacts || []).map(normalizePhone))]
          .filter(n => n.length === 10 && n !== myClean);
        const matched = usersCol
          ? await usersCol.find({ phone: { $in: cleanList } }, { projection: { _id: 0, phone: 1, name: 1 } }).toArray()
          : [];
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ users: matched }));
      }
    } catch (e) {}
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('WhatsApp Lite Server v2 Running');
  });
});

// 4. WebSocket Real-Time Delivery + Offline Queue + FCM Wakeup
const wss = new WebSocket.Server({ server });

wss.on('connection', async (ws, req) => {
  const userPhone = normalizePhone(new URL(req.url, 'http://localhost').searchParams.get('user'));
  if (!userPhone) return;

  onlineSockets.set(userPhone, ws);

  // Flush any queued offline messages immediately upon reconnect
  if (queueCol) {
    const pending = await queueCol.find({ to: userPhone }).sort({ createdAt: 1 }).toArray();
    for (const item of pending) {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(item.payload));
        await queueCol.deleteOne({ _id: item._id });
      }
    }
  }

  ws.on('message', async (raw) => {
    try {
      const data = JSON.parse(raw);
      data.from = userPhone;
      data.timestamp = data.timestamp || Date.now();
      const targetPhone = normalizePhone(data.to);
      const targetSocket = onlineSockets.get(targetPhone);

      if (targetSocket && targetSocket.readyState === WebSocket.OPEN) {
        targetSocket.send(JSON.stringify(data));
      } else {
        // Queue chat/media messages if recipient is offline
        if (queueCol && (data.type === 'chat' || data.type === 'media')) {
          await queueCol.insertOne({ to: targetPhone, payload: data, createdAt: new Date() });
        }
        // Send FCM Push Notification to wake up recipient's phone
        if (usersCol) {
          const recipient = await usersCol.findOne({ phone: targetPhone });
          const sender = await usersCol.findOne({ phone: userPhone });
          const senderName = sender?.name || userPhone;
          const preview = data.type === 'offer'
            ? (data.isVideo ? 'Incoming Video Call' : 'Incoming Voice Call')
            : (data.type === 'media' ? '📷 Sent an image' : (data.text || 'New message'));

          await sendPushNotification(recipient?.fcmToken, senderName, preview, {
            from: userPhone,
            type: data.type
          });
        }
      }
    } catch (e) {}
  });

  ws.on('close', () => {
    if (onlineSockets.get(userPhone) === ws) onlineSockets.delete(userPhone);
  });
});

server.listen(PORT, () => console.log(`Listening on ${PORT}`));
