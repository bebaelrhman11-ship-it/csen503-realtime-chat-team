// CSEN 503 mobile web client.
//
// What the client adds on top of the server's transport guarantees:
// - Auto-reconnect: when the socket drops, it reconnects with back-off.
// - No loss: every outgoing message waits in an outbox (saved in localStorage)
//   and is resent with the SAME id until the server ACKs it.
// - No duplication: the server ignores a repeated (sender, id), and the client
//   stores messages by "from|id", so a message is shown once.
// - Instant sync: after every (re)connect the client sends {type:"sync"}, so
//   messages sent while it was offline appear without a manual refresh.
//   It asks for after=0 and de-duplicates locally: seq is global, so a gap in
//   one user's seq numbers is normal and "after=last seq" could skip a message
//   that was delivered out of order.
// - Heartbeat: a socket that went quiet is probed with a ping and dropped if
//   the server stays silent, so a dead phone connection is noticed in ~9 s.

const LABEL = /^[\p{L}\p{N}_.-]+$/u; // same character rule as the server
const RESEND_AFTER_MS = 3000;
const MAX_ATTEMPTS = 10;
const STATUS_RANK = { failed: 0, pending: 1, sent: 2, received: 2 };

const state = {
  me: null,
  protocol: "json",
  token: null,         // from /api/login or /api/register; empty for guests
  codec: null,
  socket: null,
  connected: false,
  stopped: false,
  reconnectDelay: 1000,
  reconnectTimer: null,
  lastHeard: 0,        // Date.now() of the last frame from the server
  latencyTestRunning: false,
  messages: new Map(), // "from|id" -> message
  outbox: new Map(),   // id -> { frame, lastSent, attempts }
  sentAt: new Map(),   // id -> performance.now() when first sent (ACK latency)
  ackSamples: [],
  online: [],
  rooms: new Set(),
  active: null,        // "dm:<user>" or "room:<room>"
  unread: new Map(),
  drafts: new Map(),   // conversation -> unsent text typed there
};

const $ = (id) => document.getElementById(id);

// ---------- storage (wrapped: storage can be unavailable on some phones) ----------

function storageKey(name) {
  return `csen503:${state.me}:${name}`;
}

function load(key, fallback) {
  try {
    const raw = localStorage.getItem(key);
    return raw ? JSON.parse(raw) : fallback;
  } catch {
    return fallback;
  }
}

function save(key, value) {
  try {
    localStorage.setItem(key, JSON.stringify(value));
  } catch {
    /* storage full or blocked: the app still works in memory */
  }
}

let saveTimer = null;
function persist() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    save(storageKey("messages"), [...state.messages.values()].slice(-2000));
    save(storageKey("outbox"), [...state.outbox.values()].map((entry) => entry.frame));
    save(storageKey("drafts"), [...state.drafts]);
  }, 200);
}

// ---------- message bookkeeping ----------

function messageKey(message) {
  return `${message.from}|${message.id}`;
}

function conversationOf(message) {
  if (message.kind === "group") return `room:${message.room}`;
  return `dm:${message.from === state.me ? message.to : message.from}`;
}

// Insert or update one message; returns true if it was new.
function upsert(message, status) {
  const key = messageKey(message);
  const existing = state.messages.get(key);
  const bestStatus = existing && STATUS_RANK[existing.status] > STATUS_RANK[status]
    ? existing.status : status;
  state.messages.set(key, { ...existing, ...message, status: bestStatus });

  if (!existing && message.from !== state.me) {
    const conversation = conversationOf(message);
    if (conversation !== state.active || document.hidden) {
      state.unread.set(conversation, (state.unread.get(conversation) || 0) + 1);
    }
  }
  return !existing;
}

function newId() {
  const bytes = new Uint8Array(8);
  crypto.getRandomValues(bytes); // works on plain http, unlike crypto.randomUUID
  const hex = [...bytes].map((b) => b.toString(16).padStart(2, "0")).join("");
  return `${state.me}-${Date.now().toString(36)}-${hex}`;
}

// ---------- socket ----------

function sendFrame(frame) {
  if (!state.connected || state.socket?.readyState !== WebSocket.OPEN) return false;
  state.socket.send(state.codec.encode(frame));
  return true;
}

function connect() {
  clearTimeout(state.reconnectTimer);
  if (state.socket && state.socket.readyState <= WebSocket.OPEN) return;

  const scheme = location.protocol === "https:" ? "wss" : "ws";
  const token = state.token ? `&token=${encodeURIComponent(state.token)}` : "";
  const url = `${scheme}://${location.host}/ws/${encodeURIComponent(state.me)}?protocol=${state.protocol}${token}`;
  setStatus("connecting");
  const socket = new WebSocket(url);
  state.socket = socket;

  socket.onmessage = (event) => {
    if (socket !== state.socket) return;
    state.lastHeard = Date.now();
    handleRaw(event.data);
  };
  socket.onclose = (event) => {
    if (socket !== state.socket) return;
    state.connected = false;
    setStatus("offline");
    if (event.code === 4401) {
      // Registered name without a valid token: back to the sign-in screen.
      logout("This username is registered. Sign in with its password.");
      return;
    }
    if (event.code === 4000) {
      state.stopped = true;
      toast("This account was opened in another tab or phone.");
      return;
    }
    if (!state.stopped) scheduleReconnect();
  };
}

// ---------- heartbeat: notice a dead connection (e.g. airplane mode) ----------
// A phone that loses its network often keeps a "open" socket that can no
// longer carry anything. Every 3 s, if nothing came from the server for 4 s,
// we ping; if still nothing after 9 s the socket is treated as dead, dropped,
// and a new one is opened. The new socket syncs, so missed messages appear
// by themselves once the phone is back online.
const HEARTBEAT_IDLE_MS = 4000;
const HEARTBEAT_DEAD_MS = 9000;
const HEARTBEAT_CHECK_MS = 3000;

// The latency test counts every pong as one of its samples, so the heartbeat
// stays quiet while the test runs (the test's own pings keep the socket busy).
function heartbeatPing() {
  if (!state.latencyTestRunning) sendFrame({ type: "ping" });
}

function dropSocket() {
  const socket = state.socket;
  state.socket = null;
  state.connected = false;
  if (socket) {
    socket.onmessage = socket.onclose = null;
    try {
      socket.close(1000, "no heartbeat");
    } catch {
      /* already closed */
    }
  }
  setStatus("offline");
  if (!state.stopped) scheduleReconnect();
}

setInterval(() => {
  if (!state.connected || state.stopped) return;
  const silent = Date.now() - state.lastHeard;
  if (silent > HEARTBEAT_DEAD_MS) dropSocket();
  else if (silent > HEARTBEAT_IDLE_MS) heartbeatPing();
}, HEARTBEAT_CHECK_MS);

function scheduleReconnect() {
  clearTimeout(state.reconnectTimer);
  state.reconnectTimer = setTimeout(connect, state.reconnectDelay);
  state.reconnectDelay = Math.min(state.reconnectDelay * 2, 8000);
}

// Resend every message the server has not ACKed yet.
function flushOutbox(force) {
  const now = Date.now();
  let changed = false;
  for (const [id, entry] of state.outbox) {
    if (!force && now - entry.lastSent < RESEND_AFTER_MS) continue;
    if (entry.attempts >= MAX_ATTEMPTS) {
      // The server keeps refusing it (e.g. an invalid recipient): stop retrying.
      state.outbox.delete(id);
      const key = `${state.me}|${id}`;
      const message = state.messages.get(key);
      if (message) state.messages.set(key, { ...message, status: "failed" });
      changed = true;
      continue;
    }
    if (sendFrame(entry.frame)) {
      entry.lastSent = now;
      entry.attempts += 1;
    }
  }
  if (changed || force) {
    persist();
    render();
  }
}

// ---------- incoming frames ----------

function handleRaw(raw) {
  let frame;
  try {
    frame = state.codec.decode(raw);
  } catch (error) {
    console.warn("Could not decode frame", error, raw);
    return;
  }

  switch (frame.type) {
    case "connected":
      state.connected = true;
      state.lastHeard = Date.now();
      state.reconnectDelay = 1000;
      state.rooms = new Set(frame.rooms || []);
      setStatus("online");
      sendFrame({ type: "sync", after: 0 });
      flushOutbox(true);
      break;
    case "users":
      state.online = frame.online || [];
      break;
    case "history": {
      // Messages missed while offline: one chime for the whole batch.
      let latestNew = null;
      for (const message of frame.messages || []) {
        const mine = message.from === state.me;
        if (upsert(message, mine ? "sent" : "received") && !mine) latestNew = message;
      }
      if (latestNew) notifyIncoming(latestNew);
      break;
    }
    case "ack":
      if (state.outbox.delete(frame.message.id)) Sounds.sent();
      recordLatency(frame.message.id);
      upsert(frame.message, "sent");
      break;
    case "chat":
    case "group_chat": {
      const mine = frame.message.from === state.me;
      if (upsert(frame.message, mine ? "sent" : "received") && !mine) notifyIncoming(frame.message);
      break;
    }
    case "room_joined":
      state.rooms.add(frame.room);
      openConversation(`room:${frame.room}`);
      toast(`Joined #${frame.room} (${frame.members.length} members)`);
      break;
    case "room_left":
      state.rooms.delete(frame.room);
      break;
    case "pong":
      resolvePing();
      break;
    case "error":
      toast(frame.reason);
      break;
    default:
      break; // pong and future types need no UI
  }
  persist();
  render();
}

// Sound + vibration for every new incoming message; a system notification
// too when the tab is in the background (only on https or localhost, where
// browsers allow notifications).
function notifyIncoming(message) {
  Sounds.incoming();
  try {
    navigator.vibrate?.([40, 60, 40]); // Android; iPhone browsers ignore it
  } catch {
    /* vibration not allowed */
  }
  if (document.hidden && "Notification" in window && Notification.permission === "granted") {
    try {
      const title = message.kind === "group" ? `${message.from} in #${message.room}` : message.from;
      new Notification(title, { body: message.text, tag: conversationOf(message) });
    } catch {
      /* some mobile browsers only allow notifications from a service worker */
    }
  }
}

function askNotificationPermission() {
  if ("Notification" in window && window.isSecureContext && Notification.permission === "default") {
    Notification.requestPermission().catch(() => {});
  }
}

function recordLatency(id) {
  const started = state.sentAt.get(id);
  if (started === undefined) return;
  state.sentAt.delete(id);
  state.ackSamples.push(performance.now() - started);
  if (state.ackSamples.length > 20) state.ackSamples.shift();
}

// ---------- user actions ----------

function sendMessage(text) {
  const [kind, target] = splitConversation(state.active);
  const id = newId();
  const frame = kind === "room"
    ? { type: "group_chat", id, room: target, text }
    : { type: "chat", id, to: target, text };

  upsert({ id, from: state.me, to: target, room: kind === "room" ? target : undefined,
    text, ts: Date.now() / 1000, kind: kind === "room" ? "group" : "direct" }, "pending");
  state.outbox.set(id, { frame, lastSent: 0, attempts: 0 });
  if (state.connected) state.sentAt.set(id, performance.now());
  flushOutbox(true);
}

// A message that failed (the server refused it MAX_ATTEMPTS times) goes back
// into the outbox with the SAME id. If an earlier try did reach the server,
// its (sender, id) check drops the repeat, so the message is never shown twice.
function retryMessage(message) {
  const frame = message.kind === "group"
    ? { type: "group_chat", id: message.id, room: message.room, text: message.text }
    : { type: "chat", id: message.id, to: message.to, text: message.text };
  upsert(message, "pending");
  state.outbox.set(message.id, { frame, lastSent: 0, attempts: 0 });
  if (state.connected) state.sentAt.set(message.id, performance.now());
  flushOutbox(true);
}

function splitConversation(conversation) {
  const at = conversation.indexOf(":");
  return [conversation.slice(0, at), conversation.slice(at + 1)];
}

// Each chat keeps its own unsent text, so what was typed for one person is
// never sent to the next chat that gets opened.
function setDraft(conversation, text) {
  if (!conversation) return;
  if (text.trim()) state.drafts.set(conversation, text);
  else state.drafts.delete(conversation);
  persist();
}

function openConversation(conversation) {
  const input = $("message-input");
  if (conversation !== state.active) {
    setDraft(state.active, input.value);
    input.value = state.drafts.get(conversation) || "";
  }
  state.active = conversation;
  state.unread.delete(conversation);
  $("app-view").classList.add("chat-open");
  render();
  fitComposer();
  input.focus();
}

// ---------- rendering ----------

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function formatTime(ts) {
  return new Date(ts * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

// "Today", "Yesterday", "8 Dec" (or "8 Dec 2025" for another year).
function dayLabel(ts) {
  const date = new Date(ts * 1000);
  const today = new Date();
  const yesterday = new Date(today.getFullYear(), today.getMonth(), today.getDate() - 1);
  if (date.toDateString() === today.toDateString()) return "Today";
  if (date.toDateString() === yesterday.toDateString()) return "Yesterday";
  const options = { day: "numeric", month: "short" };
  if (date.getFullYear() !== today.getFullYear()) options.year = "numeric";
  return date.toLocaleDateString([], options);
}

function sameDay(a, b) {
  return new Date(a * 1000).toDateString() === new Date(b * 1000).toDateString();
}

function conversationLabel(conversation) {
  const [kind, target] = splitConversation(conversation);
  return kind === "room" ? `# ${target}` : target;
}

function setStatus(status) {
  $("status-dot").className = `dot ${status === "online" ? "online" : status === "offline" ? "offline" : ""}`;
  $("status-text").textContent = {
    online: "Connected",
    offline: "Offline – reconnecting…",
    connecting: "Connecting…",
  }[status];
}

// Avatar colour is derived from the name, so each user keeps the same colour.
function hueOf(name) {
  let hue = 0;
  for (const char of name) hue = (hue * 31 + char.codePointAt(0)) % 360;
  return hue;
}

function avatar(name, { room = false, small = false, online = false } = {}) {
  const classes = ["avatar", small && "small", room && "room", online && "is-online"].filter(Boolean);
  const node = el("span", classes.join(" "), room ? "#" : [...name][0] || "?");
  node.style.setProperty("--hue", hueOf(name));
  return node;
}

function render() {
  if (!state.me) return;
  renderSidebar();
  renderChat();
  const samples = state.ackSamples;
  $("latency").textContent = samples.length
    ? `ACK ${Math.round(samples.reduce((a, b) => a + b, 0) / samples.length)} ms` : "";
  const unread = [...state.unread.values()].reduce((a, b) => a + b, 0);
  document.title = unread ? `(${unread}) CSEN 503 Chat` : "CSEN 503 Chat";
}

function renderSidebar() {
  const chips = $("online-list");
  chips.replaceChildren(...state.online.map((name) => {
    const chip = el("button", "chip");
    chip.type = "button";
    chip.append(avatar(name, { small: true, online: true }), el("span", "", name === state.me ? "You" : name));
    chip.onclick = () => openConversation(`dm:${name}`);
    return chip;
  }));

  // Latest message per conversation, plus joined rooms with no messages yet.
  const latest = new Map();
  for (const message of state.messages.values()) {
    const conversation = conversationOf(message);
    const current = latest.get(conversation);
    if (!current || message.ts > current.ts) latest.set(conversation, message);
  }
  for (const room of state.rooms) {
    if (!latest.has(`room:${room}`)) latest.set(`room:${room}`, null);
  }
  for (const conversation of [state.active, ...state.drafts.keys()]) {
    if (conversation && !latest.has(conversation)) latest.set(conversation, null);
  }

  const query = ($("chat-search")?.value || "").trim().toLowerCase();
  const items = [...latest.entries()]
    .sort((a, b) => (b[1]?.ts ?? 0) - (a[1]?.ts ?? 0))
    .filter(([conversation, message]) => {
      if (!query) return true;
      const label = conversationLabel(conversation).toLowerCase();
      const preview = message?.text?.toLowerCase() || "";
      return label.includes(query) || preview.includes(query);
    })
    .map(([conversation, message]) => {
      const [kind, target] = splitConversation(conversation);
      const unread = state.unread.get(conversation);
      const item = el("li", [conversation === state.active && "active", unread && "has-unread"].filter(Boolean).join(" "));
      const top = el("div", "conv-top");
      top.append(el("strong", "", conversationLabel(conversation)));
      if (message) top.append(el("time", "", formatTime(message.ts)));
      const text = el("div", "conv-text");
      const draft = conversation !== state.active && state.drafts.get(conversation);
      const preview = message
        ? `${message.from === state.me ? "You: " : kind === "room" ? `${message.from}: ` : ""}${message.text}`
        : "No messages yet";
      const previewNode = el("span", "preview", draft || preview);
      if (draft) previewNode.prepend(el("span", "draft-label", "Draft: "));
      text.append(top, previewNode);
      item.append(avatar(target, { room: kind === "room", online: kind === "dm" && state.online.includes(target) }), text);
      if (unread) item.append(el("span", "unread", String(unread)));
      item.onclick = () => openConversation(conversation);
      return item;
    });
  $("conversation-list").replaceChildren(...items);
}

// New bubbles get a short "pop" animation. Each render rebuilds the list, so
// the animation is continued with a negative delay instead of restarting.
const BUBBLE_MS = 300;
const firstSeen = new Map(); // message key -> performance.now() when first drawn
let lastRenderedConversation = null;
let lastRenderedNewest = null; // key of the newest message in the last render

function renderChat() {
  const conversation = state.active;
  const input = $("message-input");
  const sendButton = $("composer").querySelector("button");
  const chatAvatar = $("chat-avatar");
  if (!conversation) {
    $("chat-name").textContent = "Pick a chat";
    $("chat-sub").textContent = "";
    chatAvatar.classList.add("hidden");
    $("leave-room").classList.add("hidden");
    $("message-list").replaceChildren();
    $("jump-new").classList.add("hidden");
    input.disabled = sendButton.disabled = true;
    return;
  }

  const [kind, target] = splitConversation(conversation);
  const isRoom = kind === "room";
  const joined = isRoom && state.rooms.has(target);
  const online = !isRoom && state.online.includes(target);
  $("chat-name").textContent = conversationLabel(conversation);
  const sub = $("chat-sub");
  sub.textContent = isRoom
    ? (joined ? "group chat" : "you left this room")
    : (online ? "online" : "offline – delivered when they reconnect");
  sub.classList.toggle("online", online);
  chatAvatar.replaceWith(Object.assign(avatar(target, { room: isRoom, online }), { id: "chat-avatar" }));
  $("leave-room").classList.toggle("hidden", !joined);
  input.disabled = sendButton.disabled = isRoom && !joined;

  const list = $("message-list");
  const nearBottom = list.scrollHeight - list.scrollTop - list.clientHeight < 80;
  const messages = [...state.messages.values()]
    .filter((message) => conversationOf(message) === conversation)
    // Server order (seq) first; messages still waiting for an ACK go last.
    .sort((a, b) => (a.seq ?? Infinity) - (b.seq ?? Infinity) || a.ts - b.ts);

  const now = performance.now();
  const animate = conversation === lastRenderedConversation;
  lastRenderedConversation = conversation;

  if (!messages.length) {
    list.replaceChildren(el("li", "empty", "No messages yet. Say hi 👋"));
    $("jump-new").classList.add("hidden");
    lastRenderedNewest = null;
    return;
  }

  list.replaceChildren(...messages.flatMap((message, index) => {
    const key = messageKey(message);
    if (!firstSeen.has(key)) firstSeen.set(key, animate ? now : -Infinity);
    const age = now - firstSeen.get(key);

    const mine = message.from === state.me;
    const previous = messages[index - 1];
    const newDay = !previous || !sameDay(previous.ts, message.ts);
    const continued = !newDay && previous.from === message.from && message.ts - previous.ts < 300;
    const item = el("li", ["msg", mine && "mine", continued && "cont",
      message.status === "failed" && "failed", age < BUBBLE_MS && "fresh"].filter(Boolean).join(" "));
    if (age < BUBBLE_MS) item.style.animationDelay = `-${Math.round(age)}ms`;
    item.style.setProperty("--hue", hueOf(message.from));

    if (isRoom && !mine && !continued) item.append(el("span", "from", message.from));
    item.append(document.createTextNode(message.text));
    const tick = { pending: " ⏱", sent: " ✓", received: "", failed: " ✗ not sent · tap to retry" }[message.status] ?? "";
    item.append(el("span", "meta", `${formatTime(message.ts)}${mine ? tick : ""}`));
    if (mine && message.status === "failed") {
      item.tabIndex = 0;
      item.setAttribute("role", "button");
      item.title = "Send again";
      item.onclick = () => retryMessage(message);
      item.onkeydown = (event) => {
        if (event.key === "Enter" || event.key === " ") {
          event.preventDefault();
          retryMessage(message);
        }
      };
    }
    if (!newDay) return [item];
    const separator = el("li", "day-sep");
    separator.append(el("span", "", dayLabel(message.ts)));
    return [separator, item];
  }));

  // Jump to the newest message when a chat opens, when already at the bottom,
  // or when I just sent one. If I scrolled up to read older messages, a new
  // incoming message shows the "New messages" button instead of jumping.
  const newest = messages.at(-1);
  const newestKey = messageKey(newest);
  const arrived = animate && lastRenderedNewest !== null && newestKey !== lastRenderedNewest;
  lastRenderedNewest = newestKey;
  if (nearBottom || !animate || (arrived && newest.from === state.me)) {
    list.scrollTop = list.scrollHeight;
    $("jump-new").classList.add("hidden");
  } else if (arrived) {
    $("jump-new").classList.remove("hidden");
  }
}

// An instant jump: every incoming frame (even a heartbeat pong) rebuilds the
// list, which would cut a smooth scroll short halfway.
function scrollToNewest() {
  const list = $("message-list");
  list.scrollTop = list.scrollHeight;
  $("jump-new").classList.add("hidden");
}

$("jump-new").addEventListener("click", scrollToNewest);
$("message-list").addEventListener("scroll", () => {
  const list = $("message-list");
  if (list.scrollHeight - list.scrollTop - list.clientHeight < 80) $("jump-new").classList.add("hidden");
}, { passive: true });

let toastTimer = null;
function toast(text) {
  const box = $("toast");
  box.textContent = text;
  box.classList.remove("hidden");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => box.classList.add("hidden"), 3500);
}

// Live filter for the conversation list.
$("chat-search").addEventListener("input", renderSidebar);

// ---------- start / stop ----------

function start(username, protocol, token = null) {
  state.token = token;
  state.me = username;
  state.protocol = protocol;
  state.codec = CODECS[protocol];
  state.stopped = false;
  state.messages = new Map(load(storageKey("messages"), []).map((m) => [messageKey(m), m]));
  state.outbox = new Map(load(storageKey("outbox"), [])
    .map((frame) => [frame.id, { frame, lastSent: 0, attempts: 0 }]));
  state.drafts = new Map(load(storageKey("drafts"), []));

  save("csen503:last", { username, protocol, token, active: true });
  $("me-name").textContent = username;
  $("me-avatar").replaceWith(Object.assign(avatar(username), { id: "me-avatar" }));
  updateSoundButton();
  $("protocol-badge").textContent = protocol === "text" ? "TXT1" : "JSON";
  $("login-view").classList.add("hidden");
  $("app-view").classList.remove("hidden");
  render();
  connect();
}

function logout(message) {
  state.stopped = true;
  clearTimeout(state.reconnectTimer);
  state.socket?.close(1000, "logout");
  const loginError = typeof message === "string" ? message : null;
  save("csen503:last", { ...load("csen503:last", {}), active: false, token: null, loginError });
  location.reload();
}

// Accounts: "Create account" registers, "Sign in" checks the password, and an
// empty password joins as a guest (only works for names nobody registered).
$("login-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const username = $("username").value.trim();
  const password = $("password").value;
  const mode = event.submitter?.value === "register" ? "register" : "login";
  const error = $("login-error");
  if (!LABEL.test(username)) {
    error.textContent = "Use letters, digits, dots, underscores or hyphens only.";
    return;
  }
  if (mode === "register" && password.length < 6) {
    error.textContent = "Choose a password of at least 6 characters.";
    return;
  }
  Sounds.unlock();               // the Join tap allows sound from now on
  askNotificationPermission();

  let token = null;
  if (password) {
    error.textContent = mode === "register" ? "Creating account…" : "Signing in…";
    try {
      const response = await fetch(`/api/${mode}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ username, password }),
      });
      const data = await response.json();
      if (!response.ok) {
        error.textContent = typeof data.detail === "string" ? data.detail : "Sign in failed.";
        return;
      }
      token = data.token;
    } catch {
      error.textContent = "Server unreachable.";
      return;
    }
  }
  error.textContent = "";
  $("password").value = "";
  start(username, $("protocol").value, token);
});

// ---------- latency test (performance metric: round trip from this phone) ----------

let pendingPing = null;

function resolvePing() {
  pendingPing?.();
  pendingPing = null;
}

function pingOnce(timeoutMs = 3000) {
  return new Promise((resolve, reject) => {
    const started = performance.now();
    const timer = setTimeout(() => {
      pendingPing = null;
      reject(new Error("timeout"));
    }, timeoutMs);
    pendingPing = () => {
      clearTimeout(timer);
      resolve(performance.now() - started);
    };
    if (!sendFrame({ type: "ping" })) {
      clearTimeout(timer);
      pendingPing = null;
      reject(new Error("offline"));
    }
  });
}

$("latency-test").addEventListener("click", async () => {
  const button = $("latency-test");
  if (button.disabled) return;
  button.disabled = true;
  state.latencyTestRunning = true;
  const samples = [];
  try {
    for (let i = 0; i < 20; i += 1) {
      button.textContent = `${i + 1}/20`;
      samples.push(await pingOnce());
    }
    samples.sort((a, b) => a - b);
    const average = samples.reduce((a, b) => a + b, 0) / samples.length;
    toast(`Ping x20 (${state.protocol}): avg ${average.toFixed(1)} ms · min ${samples[0].toFixed(1)} · max ${samples.at(-1).toFixed(1)} ms`);
  } catch (error) {
    toast(`Latency test stopped: ${error.message}`);
  } finally {
    state.latencyTestRunning = false;
    button.disabled = false;
    button.textContent = "Test";
  }
});

function updateSoundButton() {
  const button = $("sound-toggle");
  button.textContent = Sounds.enabled ? "🔔" : "🔕";
  button.title = Sounds.enabled ? "Sound on" : "Sound off";
}

$("sound-toggle").addEventListener("click", () => {
  Sounds.enabled = !Sounds.enabled;
  save("csen503:sound", Sounds.enabled);
  Sounds.unlock();
  askNotificationPermission();
  updateSoundButton();
  if (Sounds.enabled) Sounds.incoming(); // preview
});

// Browsers (especially iPhone Safari) only allow audio after a tap.
for (const type of ["pointerdown", "touchend", "keydown"]) {
  document.addEventListener(type, () => Sounds.unlock(), { passive: true });
}
Sounds.enabled = load("csen503:sound", true);

$("composer").addEventListener("submit", (event) => {
  event.preventDefault();
  const input = $("message-input");
  const text = input.value; // sent exactly as typed: new lines, tabs, quotes, \n
  if (!text.trim() || !state.active) return;
  sendMessage(text);
  input.value = "";
  setDraft(state.active, "");
  fitComposer();
});

// The message box is a textarea so a message can have several lines.
// With a keyboard, Enter sends and Shift+Enter adds a line; on a phone the
// Enter key adds a line and the Send button sends.
function fitComposer() {
  const input = $("message-input");
  input.style.height = "auto";
  input.style.height = `${Math.min(input.scrollHeight, 140)}px`;
}
$("message-input").addEventListener("input", () => {
  fitComposer();
  setDraft(state.active, $("message-input").value);
});
$("message-input").addEventListener("keydown", (event) => {
  const keyboard = window.matchMedia("(pointer: fine)").matches;
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing && keyboard) {
    event.preventDefault();
    $("composer").requestSubmit();
  }
});

$("new-dm").addEventListener("submit", (event) => {
  event.preventDefault();
  const name = $("new-dm-name").value.trim();
  if (!LABEL.test(name)) return toast("Enter a valid username");
  $("new-dm-name").value = "";
  openConversation(`dm:${name}`);
});

$("join-room").addEventListener("submit", (event) => {
  event.preventDefault();
  const room = $("join-room-name").value.trim();
  if (!LABEL.test(room)) return toast("Room names use letters, digits, dots, underscores or hyphens");
  if (!sendFrame({ type: "join_room", room })) return toast("Not connected yet");
  $("join-room-name").value = "";
});

$("leave-room").addEventListener("click", () => {
  const [, room] = splitConversation(state.active);
  sendFrame({ type: "leave_room", room });
});

$("back").addEventListener("click", () => {
  $("app-view").classList.remove("chat-open");
});

$("logout").addEventListener("click", logout);

// Phones pause background tabs; reconnect as soon as the page is back.
document.addEventListener("visibilitychange", () => {
  if (document.hidden || !state.me) return;
  // Messages that arrived while the tab was hidden are now seen.
  if (state.active) state.unread.delete(state.active);
  render();
  if (!state.connected && !state.stopped) connect();
});
// Network back (airplane mode off): reconnect, or, if the old socket still
// looks open, sync now and let the heartbeat drop it if it is really dead.
window.addEventListener("online", () => {
  if (!state.me || state.stopped) return;
  state.reconnectDelay = 1000;
  if (!state.connected) {
    clearTimeout(state.reconnectTimer);
    connect();
  } else {
    sendFrame({ type: "sync", after: 0 });
    heartbeatPing();
  }
});
// Network gone: drop the socket at once instead of waiting for the heartbeat.
window.addEventListener("offline", () => {
  if (state.me && state.connected) dropSocket();
});
setInterval(() => {
  if (state.connected) flushOutbox(false);
}, 1000);

// Resume the last session after a page reload.
const last = load("csen503:last", null);
if (last) {
  $("username").value = last.username || "";
  $("protocol").value = last.protocol || "json";
  if (last.active && LABEL.test(last.username || "")) start(last.username, last.protocol || "json", last.token || null);
  if (last.loginError) {
    $("login-error").textContent = last.loginError;
    save("csen503:last", { ...last, loginError: null });
  }
}
