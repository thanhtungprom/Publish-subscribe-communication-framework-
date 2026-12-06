/**
 * Pub/Sub Broker Studio — Decoupled Frontend Client
 * Communicates with web/backend strictly via WebSocket (/ws) and REST (/api/*).
 */

const state = {
  ws: null,
  connected: false,
  subscribedTopics: new Set(),
  feedItems: [],
  maxFeedItems: 250,
};

// DOM references
const el = {
  backendUrl: document.getElementById("backendUrl"),
  brokerHost: document.getElementById("brokerHost"),
  brokerPort: document.getElementById("brokerPort"),
  clientId: document.getElementById("clientId"),
  btnConnect: document.getElementById("btnConnect"),
  btnDisconnect: document.getElementById("btnDisconnect"),
  btnPing: document.getElementById("btnPing"),
  rttBadge: document.getElementById("rttBadge"),
  statusBadge: document.getElementById("statusBadge"),
  statusText: document.getElementById("statusText"),

  subscribeForm: document.getElementById("subscribeForm"),
  subTopic: document.getElementById("subTopic"),
  subscribedList: document.getElementById("subscribedList"),
  subCountBadge: document.getElementById("subCountBadge"),

  publishForm: document.getElementById("publishForm"),
  pubTopic: document.getElementById("pubTopic"),
  pubPayload: document.getElementById("pubPayload"),
  btnSampleJson: document.getElementById("btnSampleJson"),
  publishAck: document.getElementById("publishAck"),

  btnRefreshTopics: document.getElementById("btnRefreshTopics"),
  topicsTableBody: document.getElementById("topicsTableBody"),

  feedFilter: document.getElementById("feedFilter"),
  msgCountBadge: document.getElementById("msgCountBadge"),
  btnClearFeed: document.getElementById("btnClearFeed"),
  messageFeed: document.getElementById("messageFeed"),

  loadTestForm: document.getElementById("loadTestForm"),
  ltTopic: document.getElementById("ltTopic"),
  ltSubs: document.getElementById("ltSubs"),
  ltPubs: document.getElementById("ltPubs"),
  ltMsgs: document.getElementById("ltMsgs"),
  ltSize: document.getElementById("ltSize"),
  btnRunLoadTest: document.getElementById("btnRunLoadTest"),
  loadTestResult: document.getElementById("loadTestResult"),
  loadTestError: document.getElementById("loadTestError"),
};

// Initialize defaults
function initDefaults() {
  const defaultHost = window.location.hostname || "127.0.0.1";
  const protocol = window.location.protocol === "https:" ? "https:" : "http:";
  el.backendUrl.value = `${protocol}//${defaultHost}:8000`;
  el.clientId.value = `web-${Math.random().toString(36).slice(2, 7)}`;
}

function getBackendHttpBase() {
  return el.backendUrl.value.trim().replace(/\/+$/, "");
}

function getBackendWsUrl() {
  const base = getBackendHttpBase();
  if (base.startsWith("https://")) return `${base.replace("https://", "wss://")}/ws`;
  if (base.startsWith("http://")) return `${base.replace("http://", "ws://")}/ws`;
  return `ws://${base}/ws`;
}

function setConnectedUI(isConnected, label = null) {
  state.connected = isConnected;
  el.statusBadge.classList.toggle("connected", isConnected);
  el.statusBadge.classList.toggle("disconnected", !isConnected);
  el.statusText.textContent = label || (isConnected ? "Đã kết nối" : "Chưa kết nối");

  el.btnConnect.disabled = isConnected;
  el.btnDisconnect.disabled = !isConnected;
  el.btnPing.disabled = !isConnected;

  document.querySelectorAll("[data-requires-conn]").forEach((btn) => {
    btn.disabled = !isConnected;
  });

  if (!isConnected) {
    state.subscribedTopics.clear();
    renderSubscribedChips();
    el.rttBadge.textContent = "";
  }
}

function sendWs(payload) {
  if (!state.ws || state.ws.readyState !== WebSocket.OPEN) {
    addFeedItem("ERROR", "", "WebSocket chưa mở.");
    return;
  }
  state.ws.send(JSON.stringify(payload));
}

function connectToBroker() {
  const host = el.brokerHost.value.trim() || "127.0.0.1";
  const port = Number(el.brokerPort.value) || 9000;
  const clientId = el.clientId.value.trim() || "web-client";

  if (state.ws) {
    state.ws.close();
    state.ws = null;
  }

  const wsUrl = getBackendWsUrl();
  el.statusText.textContent = "Đang kết nối...";

  const ws = new WebSocket(wsUrl);
  state.ws = ws;

  ws.onopen = () => {
    sendWs({ action: "connect", host, port, client_id: clientId });
  };

  ws.onmessage = (evt) => {
    const data = JSON.parse(evt.data);
    handleServerEvent(data);
  };

  ws.onerror = () => {
    addFeedItem("ERROR", "", `Không thể kết nối tới Backend WebSocket (${wsUrl}).`);
  };

  ws.onclose = () => {
    if (state.connected) {
      addFeedItem("SYSTEM", "", "Phiên WebSocket đã đóng.");
    }
    setConnectedUI(false);
    state.ws = null;
  };
}

function disconnectFromBroker() {
  if (state.ws && state.ws.readyState === WebSocket.OPEN) {
    sendWs({ action: "disconnect" });
    state.ws.close();
  }
  setConnectedUI(false);
}

function handleServerEvent(data) {
  if (data.event === "connected") {
    setConnectedUI(true, `${data.client_id} @ ${data.host}:${data.port}`);
    addFeedItem("SYSTEM", "", `Đã kết nối tới Broker ${data.host}:${data.port} với ID "${data.client_id}".`);
    sendWs({ action: "list_topics" });
    return;
  }

  if (data.event === "disconnected") {
    addFeedItem("SYSTEM", "", data.reason || "Đã ngắt kết nối.");
    setConnectedUI(false);
    return;
  }

  if (data.event === "error") {
    addFeedItem("ERROR", "", data.message || "Lỗi không xác định");
    return;
  }

  if (data.event === "frame") {
    const { msg_type, status_code, topic, payload } = data;

    if (msg_type === "SUBACK" && status_code === 200 && topic) {
      state.subscribedTopics.add(topic);
      renderSubscribedChips();
      sendWs({ action: "list_topics" });
    } else if (msg_type === "UNSUBACK" && topic) {
      state.subscribedTopics.delete(topic);
      renderSubscribedChips();
      sendWs({ action: "list_topics" });
    } else if (msg_type === "TOPIC_LIST") {
      renderTopicsTable(data.topics || []);
      return; // Avoid spamming feed on every topic refresh
    } else if (msg_type === "PONG") {
      if (typeof data.rtt_ms === "number") {
        el.rttBadge.textContent = `${data.rtt_ms} ms`;
      }
      addFeedItem("PONG", "", `RTT: ${data.rtt_ms ?? "?"} ms`);
      return;
    } else if (msg_type === "DELIVER" && payload.startsWith("Delivered to ")) {
      el.publishAck.textContent = `✓ ${payload}`;
    }

    addFeedItem(msg_type, topic, payload, status_code);
  }
}

function renderSubscribedChips() {
  const topics = Array.from(state.subscribedTopics);
  el.subCountBadge.textContent = `${topics.length} topics`;

  if (topics.length === 0) {
    el.subscribedList.innerHTML = `<span class="muted">Chưa đăng ký topic nào.</span>`;
    return;
  }

  el.subscribedList.innerHTML = "";
  topics.forEach((topic) => {
    const chip = document.createElement("span");
    chip.className = "chip";

    const nameSpan = document.createElement("span");
    nameSpan.className = "chip-name";
    nameSpan.textContent = topic;
    nameSpan.title = "Bấm để điền vào ô Publish";
    nameSpan.onclick = () => {
      el.pubTopic.value = topic;
    };

    const removeBtn = document.createElement("button");
    removeBtn.className = "chip-remove";
    removeBtn.textContent = "×";
    removeBtn.title = "Unsubscribe";
    removeBtn.onclick = () => {
      sendWs({ action: "unsubscribe", topic });
    };

    chip.append(nameSpan, removeBtn);
    el.subscribedList.appendChild(chip);
  });
}

function renderTopicsTable(topics) {
  if (!topics.length) {
    el.topicsTableBody.innerHTML = `<tr><td colspan="4" class="muted center">Broker chưa có topic nào đang hoạt động.</td></tr>`;
    return;
  }

  el.topicsTableBody.innerHTML = "";
  topics.forEach((t) => {
    const tr = document.createElement("tr");

    const tdName = document.createElement("td");
    tdName.style.fontFamily = "var(--mono)";
    tdName.textContent = t.name;

    const tdSubs = document.createElement("td");
    tdSubs.textContent = String(t.subscribers);

    const tdPub = document.createElement("td");
    tdPub.textContent = String(t.total_published);

    const tdAct = document.createElement("td");
    const btnSub = document.createElement("button");
    btnSub.className = "btn btn-ghost btn-xs";
    btnSub.textContent = state.subscribedTopics.has(t.name) ? "Chọn Pub" : "Sub";
    btnSub.onclick = () => {
      if (state.subscribedTopics.has(t.name)) {
        el.pubTopic.value = t.name;
      } else {
        sendWs({ action: "subscribe", topic: t.name });
      }
    };
    tdAct.appendChild(btnSub);

    tr.append(tdName, tdSubs, tdPub, tdAct);
    el.topicsTableBody.appendChild(tr);
  });
}

function addFeedItem(type, topic, payload, statusCode = null) {
  const now = new Date();
  const timeStr = now.toLocaleTimeString("vi-VN", { hour12: false });

  state.feedItems.unshift({ type, topic, payload, statusCode, timeStr });
  if (state.feedItems.length > state.maxFeedItems) {
    state.feedItems.pop();
  }
  renderFeed();
}

function renderFeed() {
  const filter = el.feedFilter.value.trim().toLowerCase();
  const filtered = filter
    ? state.feedItems.filter((item) => (item.topic || "").toLowerCase().includes(filter))
    : state.feedItems;

  el.msgCountBadge.textContent = String(filtered.length);

  if (filtered.length === 0) {
    el.messageFeed.innerHTML = `<div class="empty-state">Chưa có tin nhắn nào khớp bộ lọc.</div>`;
    return;
  }

  el.messageFeed.innerHTML = "";
  filtered.forEach((item) => {
    const card = document.createElement("div");
    card.className = `feed-item type-${item.type}`;

    const meta = document.createElement("div");
    meta.className = "feed-meta";

    const tags = document.createElement("div");
    tags.className = "feed-tags";

    const typeTag = document.createElement("span");
    typeTag.className = "tag";
    typeTag.textContent = item.statusCode ? `${item.type} (${item.statusCode})` : item.type;
    tags.appendChild(typeTag);

    if (item.topic) {
      const topicTag = document.createElement("span");
      topicTag.className = "tag tag-topic";
      topicTag.textContent = item.topic;
      tags.appendChild(topicTag);
    }

    const timeSpan = document.createElement("span");
    timeSpan.textContent = item.timeStr;

    meta.append(tags, timeSpan);

    const body = document.createElement("div");
    body.className = "feed-payload";
    body.textContent = item.payload || "(empty payload)";

    card.append(meta, body);
    el.messageFeed.appendChild(card);
  });
}

async function runLoadTest(evt) {
  evt.preventDefault();
  el.loadTestError.classList.add("hidden");
  el.loadTestResult.classList.add("hidden");
  el.btnRunLoadTest.disabled = true;
  el.btnRunLoadTest.textContent = "Đang bắn tải...";

  const body = {
    host: el.brokerHost.value.trim() || "127.0.0.1",
    port: Number(el.brokerPort.value) || 9000,
    topic: el.ltTopic.value.trim(),
    subs: Number(el.ltSubs.value),
    pubs: Number(el.ltPubs.value),
    msgs: Number(el.ltMsgs.value),
    payload_size: Number(el.ltSize.value),
  };

  try {
    const res = await fetch(`${getBackendHttpBase()}/api/loadtest`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });

    const data = await res.json();
    if (!res.ok) {
      throw new Error(data.detail || `HTTP ${res.status}`);
    }

    const deliveryPct = data.expected_deliveries
      ? ((data.messages_delivered / data.expected_deliveries) * 100).toFixed(1)
      : "100.0";

    const metrics = [
      ["Thời gian", `${data.elapsed_sec} s`],
      ["Publish Rate", `${data.pub_rate.toLocaleString()} msg/s`],
      ["Deliver Rate", `${data.deliver_rate.toLocaleString()} msg/s`],
      ["Băng thông", `${data.mb_per_sec} MB/s`],
      ["Giao nhận", `${data.messages_delivered.toLocaleString()} (${deliveryPct}%)`],
      ["Lỗi kết nối", `${data.errors}`],
    ];

    el.loadTestResult.innerHTML = metrics
      .map(
        ([label, val]) => `
        <div class="metric-box">
          <div class="metric-label">${label}</div>
          <div class="metric-value">${val}</div>
        </div>`
      )
      .join("");
    el.loadTestResult.classList.remove("hidden");

    if (state.connected) {
      sendWs({ action: "list_topics" });
    }
  } catch (err) {
    el.loadTestError.textContent = `Lỗi kiểm tải: ${err.message}`;
    el.loadTestError.classList.remove("hidden");
  } finally {
    el.btnRunLoadTest.disabled = false;
    el.btnRunLoadTest.textContent = "Bắn tải";
  }
}

// Wire events
el.btnConnect.addEventListener("click", connectToBroker);
el.btnDisconnect.addEventListener("click", disconnectFromBroker);
el.btnPing.addEventListener("click", () => sendWs({ action: "ping" }));
el.btnRefreshTopics.addEventListener("click", () => sendWs({ action: "list_topics" }));

el.subscribeForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const topic = el.subTopic.value.trim();
  if (!topic) return;
  sendWs({ action: "subscribe", topic });
  el.subTopic.value = "";
});

el.publishForm.addEventListener("submit", (e) => {
  e.preventDefault();
  const topic = el.pubTopic.value.trim();
  const payload = el.pubPayload.value;
  if (!topic) return;
  el.publishAck.textContent = "Đang gửi...";
  sendWs({ action: "publish", topic, payload });
});

el.btnSampleJson.addEventListener("click", () => {
  el.pubPayload.value = JSON.stringify(
    {
      sender: el.clientId.value.trim() || "web-client",
      temp: +(24 + Math.random() * 8).toFixed(1),
      ts: new Date().toISOString(),
    },
    null,
    2
  );
});

el.feedFilter.addEventListener("input", renderFeed);
el.btnClearFeed.addEventListener("click", () => {
  state.feedItems = [];
  renderFeed();
});

el.loadTestForm.addEventListener("submit", runLoadTest);

initDefaults();
setConnectedUI(false);
