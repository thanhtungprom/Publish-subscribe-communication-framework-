/**
 * PubSub Social — Simple Facebook-style Real-time Feed Frontend
 * Talks to decoupled FastAPI Backend via WebSocket (/ws).
 */

const STORAGE_KEYS = {
  USER_NAME: "pubsub_social_username",
  SETTINGS: "pubsub_social_settings",
};

function getDefaultSettings() {
  const host = window.location.hostname || "127.0.0.1";
  const proto = window.location.protocol === "https:" ? "https:" : "http:";
  return {
    backendUrl: `${proto}//${host}:8000`,
    brokerHost: "127.0.0.1",
    brokerPort: 9000,
  };
}

function loadSettings() {
  const defaults = getDefaultSettings();
  try {
    const raw = localStorage.getItem(STORAGE_KEYS.SETTINGS);
    if (!raw) return defaults;
    return { ...defaults, ...JSON.parse(raw) };
  } catch {
    return defaults;
  }
}

const state = {
  username: localStorage.getItem(STORAGE_KEYS.USER_NAME) || "",
  settings: loadSettings(),
  ws: null,
  connected: false,
  followedTopics: new Set(),
  brokerTopics: [],
  posts: [],
  topicFilter: "",
  searchQuery: "",
};

const el = {
  loginScreen: document.getElementById("loginScreen"),
  appScreen: document.getElementById("appScreen"),
  loginForm: document.getElementById("loginForm"),
  loginName: document.getElementById("loginName"),
  btnLoginSettings: document.getElementById("btnLoginSettings"),

  searchInput: document.getElementById("searchInput"),
  connPill: document.getElementById("connPill"),
  connText: document.getElementById("connText"),
  userBadge: document.getElementById("userBadge"),
  userAvatar: document.getElementById("userAvatar"),
  userNameDisplay: document.getElementById("userNameDisplay"),
  btnLogout: document.getElementById("btnLogout"),
  btnOpenSettings: document.getElementById("btnOpenSettings"),

  followForm: document.getElementById("followForm"),
  followInput: document.getElementById("followInput"),
  followCount: document.getElementById("followCount"),
  followedList: document.getElementById("followedList"),
  btnRefreshTopics: document.getElementById("btnRefreshTopics"),
  discoverList: document.getElementById("discoverList"),

  composerAvatar: document.getElementById("composerAvatar"),
  composerAuthor: document.getElementById("composerAuthor"),
  postForm: document.getElementById("postForm"),
  postTopic: document.getElementById("postTopic"),
  postContent: document.getElementById("postContent"),
  postStatus: document.getElementById("postStatus"),

  tabAll: document.getElementById("tabAll"),
  activeTopicFilterBadge: document.getElementById("activeTopicFilterBadge"),
  activeTopicFilterName: document.getElementById("activeTopicFilterName"),
  btnClearTopicFilter: document.getElementById("btnClearTopicFilter"),
  postCountLabel: document.getElementById("postCountLabel"),
  feedList: document.getElementById("feedList"),

  settingsModal: document.getElementById("settingsModal"),
  settingsForm: document.getElementById("settingsForm"),
  cfgBackendUrl: document.getElementById("cfgBackendUrl"),
  cfgBrokerHost: document.getElementById("cfgBrokerHost"),
  cfgBrokerPort: document.getElementById("cfgBrokerPort"),
  btnCloseSettings: document.getElementById("btnCloseSettings"),
  btnResetSettings: document.getElementById("btnResetSettings"),
};

function getInitials(name) {
  const clean = (name || "?").trim();
  const parts = clean.split(/\s+/);
  if (parts.length >= 2) {
    return (parts[0][0] + parts[parts.length - 1][0]).toUpperCase();
  }
  return clean.slice(0, 2).toUpperCase();
}

function getAvatarColor(name) {
  let hash = 0;
  for (let i = 0; i < name.length; i++) {
    hash = name.charCodeAt(i) + ((hash << 5) - hash);
  }
  const palette = ["#2563eb", "#7c3aed", "#059669", "#d97706", "#db2777", "#0891b2"];
  return palette[Math.abs(hash) % palette.length];
}

function getWsUrl() {
  const base = state.settings.backendUrl.trim().replace(/\/+$/, "");
  if (base.startsWith("https://")) return `${base.replace("https://", "wss://")}/ws`;
  if (base.startsWith("http://")) return `${base.replace("http://", "ws://")}/ws`;
  return `ws://${base}/ws`;
}

function setConnectionStatus(online, text) {
  state.connected = online;
  el.connPill.classList.toggle("online", online);
  el.connPill.classList.toggle("offline", !online);
  el.connText.textContent = text;
}

function sendWs(msg) {
  if (!state.ws || state.ws.readyState !== WebSocket.OPEN) return false;
  state.ws.send(JSON.stringify(msg));
  return true;
}

function enterApp(username) {
  state.username = username.trim();
  localStorage.setItem(STORAGE_KEYS.USER_NAME, state.username);

  el.loginScreen.classList.add("hidden");
  el.appScreen.classList.remove("hidden");
  el.searchInput.disabled = false;

  const initials = getInitials(state.username);
  const bg = getAvatarColor(state.username);

  el.userBadge.classList.remove("hidden");
  el.userAvatar.textContent = initials;
  el.userAvatar.style.background = bg;
  el.userNameDisplay.textContent = state.username;

  el.composerAvatar.textContent = initials;
  el.composerAvatar.style.background = bg;
  el.composerAuthor.textContent = state.username;

  connectSocket();
}

function logoutApp() {
  if (state.ws) {
    sendWs({ action: "disconnect" });
    state.ws.close();
    state.ws = null;
  }
  state.username = "";
  state.followedTopics.clear();
  state.posts = [];
  localStorage.removeItem(STORAGE_KEYS.USER_NAME);

  el.appScreen.classList.add("hidden");
  el.loginScreen.classList.remove("hidden");
  el.userBadge.classList.add("hidden");
  el.searchInput.disabled = true;
  el.loginName.value = "";
  setConnectionStatus(false, "Chưa đăng nhập");
}

function connectSocket() {
  if (state.ws) {
    state.ws.close();
    state.ws = null;
  }

  const wsUrl = getWsUrl();
  setConnectionStatus(false, "Đang kết nối...");

  const ws = new WebSocket(wsUrl);
  state.ws = ws;

  ws.onopen = () => {
    sendWs({
      action: "connect",
      host: state.settings.brokerHost,
      port: Number(state.settings.brokerPort),
      client_id: state.username,
    });
  };

  ws.onmessage = (evt) => {
    const data = JSON.parse(evt.data);
    handleServerEvent(data);
  };

  ws.onerror = () => {
    setConnectionStatus(false, "Lỗi kết nối Server");
  };

  ws.onclose = () => {
    if (state.username) {
      setConnectionStatus(false, "Mất kết nối");
    }
  };
}

function handleServerEvent(data) {
  if (data.event === "connected") {
    setConnectionStatus(true, "Trực tuyến");
    sendWs({ action: "list_topics" });
    return;
  }

  if (data.event === "disconnected" || data.event === "error") {
    if (data.event === "error") {
      el.postStatus.textContent = `Lỗi: ${data.message}`;
    } else {
      setConnectionStatus(false, "Đã ngắt kết nối");
    }
    return;
  }

  if (data.event !== "frame") return;

  const { msg_type, status_code, topic, payload } = data;

  if (msg_type === "SUBACK" && status_code === 200 && topic) {
    state.followedTopics.add(topic);
    renderFollowedTopics();
    renderDiscoverTopics();
    sendWs({ action: "list_topics" });
  } else if (msg_type === "UNSUBACK" && topic) {
    state.followedTopics.delete(topic);
    if (state.topicFilter === topic) {
      setTopicFilter("");
    }
    renderFollowedTopics();
    renderDiscoverTopics();
    sendWs({ action: "list_topics" });
  } else if (msg_type === "TOPIC_LIST") {
    state.brokerTopics = data.topics || [];
    renderDiscoverTopics();
  } else if (msg_type === "DELIVER") {
    // Ignore publish ack frame sent back to publisher
    if (payload.startsWith("Delivered to ")) {
      el.postStatus.textContent = "✓ Đã đăng bài thành công!";
      setTimeout(() => {
        if (el.postStatus.textContent.startsWith("✓")) el.postStatus.textContent = "";
      }, 2500);
      sendWs({ action: "list_topics" });
      return;
    }

    addIncomingPost(topic, payload);
  }
}

function addIncomingPost(topic, rawPayload) {
  let author = "Người dùng ẩn danh";
  let content = rawPayload;
  let createdAt = Date.now();

  try {
    const parsed = JSON.parse(rawPayload);
    if (parsed && typeof parsed === "object" && typeof parsed.content === "string") {
      author = parsed.author || author;
      content = parsed.content;
      createdAt = parsed.createdAt || createdAt;
    }
  } catch {
    // Plain text message from CLI / load_bot
  }

  state.posts.unshift({
    id: `${createdAt}-${Math.random().toString(36).slice(2, 6)}`,
    author,
    topic: topic || "chung",
    content,
    createdAt,
  });

  if (state.posts.length > 300) {
    state.posts.pop();
  }
  renderFeed();
}

function renderFollowedTopics() {
  const list = Array.from(state.followedTopics);
  el.followCount.textContent = String(list.length);

  if (list.length === 0) {
    el.followedList.innerHTML = `<p class="muted small">Bạn chưa theo dõi chủ đề nào.</p>`;
    return;
  }

  el.followedList.innerHTML = "";
  list.forEach((topic) => {
    const row = document.createElement("div");
    row.className = "topic-item";

    const name = document.createElement("span");
    name.className = "topic-item-name";
    name.textContent = `#${topic}`;
    name.title = "Lọc bảng tin theo chủ đề này";
    name.onclick = () => {
      setTopicFilter(topic);
      el.postTopic.value = topic;
    };

    const btnUnfollow = document.createElement("button");
    btnUnfollow.className = "btn-mini";
    btnUnfollow.textContent = "Bỏ theo dõi";
    btnUnfollow.onclick = () => sendWs({ action: "unsubscribe", topic });

    row.append(name, btnUnfollow);
    el.followedList.appendChild(row);
  });
}

function renderDiscoverTopics() {
  if (!state.brokerTopics.length) {
    el.discoverList.innerHTML = `<p class="muted small">Chưa có chủ đề nào trên hệ thống.</p>`;
    return;
  }

  el.discoverList.innerHTML = "";
  state.brokerTopics.forEach((t) => {
    const row = document.createElement("div");
    row.className = "topic-item";

    const info = document.createElement("div");
    info.style.minWidth = "0";

    const name = document.createElement("div");
    name.className = "topic-item-name";
    name.textContent = `#${t.name}`;
    name.onclick = () => {
      el.postTopic.value = t.name;
    };

    const meta = document.createElement("div");
    meta.className = "topic-item-meta";
    meta.textContent = `${t.subscribers} theo dõi · ${t.total_published} bài`;

    info.append(name, meta);

    const isFollowing = state.followedTopics.has(t.name);
    const btn = document.createElement("button");
    btn.className = isFollowing ? "btn-mini" : "btn-mini follow";
    btn.textContent = isFollowing ? "Đang theo dõi" : "+ Theo dõi";
    btn.onclick = () => {
      sendWs({ action: isFollowing ? "unsubscribe" : "subscribe", topic: t.name });
    };

    row.append(info, btn);
    el.discoverList.appendChild(row);
  });
}

function setTopicFilter(topic) {
  state.topicFilter = topic;
  if (topic) {
    el.activeTopicFilterBadge.classList.remove("hidden");
    el.activeTopicFilterName.textContent = `#${topic}`;
    el.tabAll.classList.remove("active");
  } else {
    el.activeTopicFilterBadge.classList.add("hidden");
    el.tabAll.classList.add("active");
  }
  renderFeed();
}

function renderFeed() {
  const q = state.searchQuery.trim().toLowerCase();
  const filtered = state.posts.filter((post) => {
    if (state.topicFilter && post.topic !== state.topicFilter) return false;
    if (!q) return true;
    return (
      post.content.toLowerCase().includes(q) ||
      post.author.toLowerCase().includes(q) ||
      post.topic.toLowerCase().includes(q)
    );
  });

  el.postCountLabel.textContent = `${filtered.length} bài viết`;

  if (filtered.length === 0) {
    el.feedList.innerHTML = `
      <div class="empty-feed">
        <p>${q || state.topicFilter ? "Không tìm thấy bài viết nào phù hợp." : "Chưa có bài viết nào."}</p>
        <p class="muted small">Hãy theo dõi chủ đề ở cột bên trái hoặc đăng bài mới!</p>
      </div>`;
    return;
  }

  el.feedList.innerHTML = "";
  filtered.forEach((post) => {
    const card = document.createElement("article");
    card.className = "post-card";

    const header = document.createElement("div");
    header.className = "post-header";

    const authorRow = document.createElement("div");
    authorRow.className = "post-author-row";

    const avatar = document.createElement("div");
    avatar.className = "avatar";
    avatar.textContent = getInitials(post.author);
    avatar.style.background = getAvatarColor(post.author);

    const meta = document.createElement("div");
    const authorEl = document.createElement("div");
    authorEl.className = "post-author";
    authorEl.textContent = post.author;

    const timeEl = document.createElement("div");
    timeEl.className = "post-time";
    timeEl.textContent = new Date(post.createdAt).toLocaleTimeString("vi-VN", {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });

    meta.append(authorEl, timeEl);
    authorRow.append(avatar, meta);

    const topicTag = document.createElement("button");
    topicTag.type = "button";
    topicTag.className = "post-topic-tag";
    topicTag.textContent = `#${post.topic}`;
    topicTag.onclick = () => setTopicFilter(post.topic);

    header.append(authorRow, topicTag);

    const body = document.createElement("div");
    body.className = "post-body";
    body.textContent = post.content;

    card.append(header, body);
    el.feedList.appendChild(card);
  });
}

// Settings Modal
function openSettings() {
  el.cfgBackendUrl.value = state.settings.backendUrl;
  el.cfgBrokerHost.value = state.settings.brokerHost;
  el.cfgBrokerPort.value = String(state.settings.brokerPort);
  el.settingsModal.classList.remove("hidden");
}

function closeSettings() {
  el.settingsModal.classList.add("hidden");
}

// Event Listeners
el.loginForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const name = el.loginName.value.trim();
  if (name) enterApp(name);
});

el.btnLogout.addEventListener("click", logoutApp);

el.followForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const topic = el.followInput.value.trim();
  if (!topic) return;
  sendWs({ action: "subscribe", topic });
  el.followInput.value = "";
});

el.btnRefreshTopics.addEventListener("click", () => {
  sendWs({ action: "list_topics" });
});

el.postForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const topic = el.postTopic.value.trim();
  const content = el.postContent.value.trim();
  if (!topic || !content) return;

  const payload = JSON.stringify({
    author: state.username,
    content,
    createdAt: Date.now(),
  });

  if (sendWs({ action: "publish", topic, payload })) {
    el.postStatus.textContent = "Đang đăng...";
    el.postContent.value = "";
    // Auto-follow the topic user just posted to if not already following, so they see their post
    if (!state.followedTopics.has(topic)) {
      sendWs({ action: "subscribe", topic });
    }
  } else {
    el.postStatus.textContent = "Chưa kết nối tới Server.";
  }
});

el.searchInput.addEventListener("input", () => {
  state.searchQuery = el.searchInput.value;
  renderFeed();
});

el.tabAll.addEventListener("click", () => setTopicFilter(""));
el.btnClearTopicFilter.addEventListener("click", () => setTopicFilter(""));

el.btnOpenSettings.addEventListener("click", openSettings);
el.btnLoginSettings.addEventListener("click", openSettings);
el.btnCloseSettings.addEventListener("click", closeSettings);
el.settingsModal.addEventListener("click", (e) => {
  if (e.target === el.settingsModal) closeSettings();
});

el.btnResetSettings.addEventListener("click", () => {
  const defaults = getDefaultSettings();
  el.cfgBackendUrl.value = defaults.backendUrl;
  el.cfgBrokerHost.value = defaults.brokerHost;
  el.cfgBrokerPort.value = String(defaults.brokerPort);
});

el.settingsForm.addEventListener("submit", (e) => {
  e.preventDefault();
  state.settings = {
    backendUrl: el.cfgBackendUrl.value.trim() || getDefaultSettings().backendUrl,
    brokerHost: el.cfgBrokerHost.value.trim() || "127.0.0.1",
    brokerPort: Number(el.cfgBrokerPort.value) || 9000,
  };
  localStorage.setItem(STORAGE_KEYS.SETTINGS, JSON.stringify(state.settings));
  closeSettings();
  if (state.username) {
    connectSocket();
  }
});

// Boot
if (state.username) {
  enterApp(state.username);
}
