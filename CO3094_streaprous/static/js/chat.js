let currentChannel = "general";
let lastList = null;
let timer = null;
const seenCounts = {};

async function login() {
  const username = document.getElementById("username").value;
  const password = document.getElementById("password").value;
  document.getElementById("error").textContent = "";

  const response = await fetch("/login", {
    method: "POST",
    headers: {
      "Content-Type": "application/json"
    },
    body: JSON.stringify({ username: username, token: password })
  });
  const result = await response.json();

  if (response.ok) {
    document.getElementById("password").value = "";
    getList();
  } else {
    document.getElementById("error").textContent = result.error;
  }
}

async function logout() {
  document.getElementById("error").textContent = "";

  const response = await fetch("/logout", {
    method: "POST",
    headers: {
      "Content-Type": "application/json"
    }
  });
  const result = await response.json();

  if (response.ok || response.status === 401) {
    showLogin();
  } else {
    document.getElementById("error").textContent = result.error;
  }
}

async function getList() {
  clearTimeout(timer);
  const response = await fetch("/get-list").catch(() => null);

  if (response !== null && response.status === 401) {
    showLogin();
    return;
  }

  clearTimeout(timer);
  timer = setTimeout(getList, 1000);

  if (response === null || !response.ok) {
    document.getElementById("connection").textContent = "Không kết nối được server";
    return;
  }

  document.getElementById("connection").textContent = "";
  lastList = await response.json();
  showChat();
}

async function sendMessage() {
  const text = document.getElementById("message-text").value;
  document.getElementById("error").textContent = "";

  let path = "/broadcast-peer";
  let message = { channel: currentChannel, text: text };
  if (currentChannel.startsWith("@")) {
    path = "/send-peer";
    message = { peer: currentChannel.slice(1), text: text };
  }

  const response = await fetch(path, {
    method: "POST",
    headers: {
      "Content-Type": "application/json"
    },
    body: JSON.stringify(message)
  });
  const result = await response.json();

  if (response.ok) {
    document.getElementById("message-text").value = "";
    getList();
  } else if (response.status === 401) {
    showLogin();
  } else {
    document.getElementById("error").textContent = result.error;
  }
}

async function sendFile() {
  const path = document.getElementById("file-path").value;
  const receiver = document.getElementById("file-receiver").value;
  document.getElementById("error").textContent = "";

  const response = await fetch("/send-file", {
    method: "POST",
    headers: {
      "Content-Type": "application/json"
    },
    body: JSON.stringify({ path: path, receiver: receiver })
  });
  const result = await response.json();

  if (response.ok) {
    document.getElementById("file-path").value = "";
    getList();
  } else if (response.status === 401) {
    showLogin();
  } else {
    document.getElementById("error").textContent = result.error;
  }
}

async function addChannel() {
  const channel = document.getElementById("channel-name").value.trim();
  document.getElementById("error").textContent = "";

  const response = await fetch("/add-list", {
    method: "POST",
    headers: {
      "Content-Type": "application/json"
    },
    body: JSON.stringify({ channel: channel })
  });
  const result = await response.json();

  if (response.ok) {
    document.getElementById("channel-name").value = "";
    lastList.channels = result.channels;
    openChannel(channel);
  } else if (response.status === 401) {
    showLogin();
  } else {
    document.getElementById("error").textContent = result.error;
  }
}

async function connectPeer(peer) {
  document.getElementById("error").textContent = "";

  const response = await fetch("/connect-peer", {
    method: "POST",
    headers: {
      "Content-Type": "application/json"
    },
    body: JSON.stringify({ peer: peer })
  });
  const result = await response.json();

  if (response.ok) {
    if (!lastList.channels.includes(result.channel)) {
      lastList.channels.push(result.channel);
    }
    openChannel(result.channel);
  } else if (response.status === 401) {
    showLogin();
  } else {
    document.getElementById("error").textContent = result.error;
  }
}

function openChannel(channel) {
  currentChannel = channel;
  showChat();
}

function showLogin() {
  clearTimeout(timer);
  document.title = "Chat";
  document.getElementById("chat-view").hidden = true;
  document.getElementById("login-view").hidden = false;
}

function showChat() {
  document.getElementById("login-view").hidden = true;
  document.getElementById("chat-view").hidden = false;
  document.getElementById("title").textContent = "Xin chào, " + lastList.username;

  if (!lastList.channels.includes(currentChannel)) {
    currentChannel = "general";
  }

  showChannels();
  showMessages();
  showUsers();
  showProgress();
  showFiles();
}

function showChannels() {
  const channelList = document.getElementById("channels");
  channelList.textContent = "";
  let totalUnread = 0;

  for (const channel of lastList.channels) {
    const count = lastList.messages.filter((message) => message.channel === channel).length;
    if (seenCounts[channel] === undefined || (channel === currentChannel && !document.hidden)) {
      seenCounts[channel] = count;
    }
    const unread = count - seenCounts[channel];
    totalUnread = totalUnread + unread;

    let name = "#" + channel;
    if (channel.startsWith("@")) {
      name = channel;
    }
    if (unread > 0) {
      name = name + " (" + unread + " mới)";
    }

    const item = addItem(channelList, name);
    item.onclick = () => openChannel(channel);
    if (channel === currentChannel) {
      item.className = "active";
    }
  }

  if (totalUnread > 0) {
    document.title = "(" + totalUnread + ") Chat";
  } else {
    document.title = "Chat";
  }
}

function showMessages() {
  if (currentChannel.startsWith("@")) {
    document.getElementById("channel-title").textContent = "Nhắn riêng với " + currentChannel.slice(1);
  } else {
    document.getElementById("channel-title").textContent = "Kênh #" + currentChannel;
  }

  const messageList = document.getElementById("messages");
  const oldScroll = messageList.scrollTop;
  const atBottom = messageList.scrollHeight - oldScroll - messageList.clientHeight < 40;
  messageList.textContent = "";

  for (const message of lastList.messages) {
    if (message.channel === currentChannel) {
      addItem(messageList, message.Sender + ": " + message.Text);
    }
  }

  if (atBottom) {
    messageList.scrollTop = messageList.scrollHeight;
  } else {
    messageList.scrollTop = oldScroll;
  }
}

function showUsers() {
  const userList = document.getElementById("users");
  const receiverSelect = document.getElementById("file-receiver");
  const oldReceiver = receiverSelect.value;
  userList.textContent = "";
  receiverSelect.textContent = "";

  for (const user of lastList.users) {
    if (user !== lastList.username) {
      const item = addItem(userList, user);
      item.onclick = () => connectPeer(user);

      const option = document.createElement("option");
      option.textContent = user;
      option.selected = user === oldReceiver;
      receiverSelect.append(option);
    }
  }
}

function showProgress() {
  const progressList = document.getElementById("progress");
  progressList.textContent = "";

  for (const file of lastList.progress) {
    let action = "Nhận";
    if (file.direction === "send") {
      action = "Gửi";
    }
    const item = addItem(progressList,
      action + " " + file.file + " (" + file.peer + "): " + file.done + "/" + file.total + " chunk");

    const bar = document.createElement("progress");
    bar.max = Math.max(file.total, 1);
    bar.value = file.done;
    item.append(bar);
  }

  for (const transfer of lastList.transfers) {
    if (transfer.status === "DONE") {
      addItem(progressList, transfer.file + " → " + transfer.receiver + ": đã gửi xong");
    } else if (transfer.status === "FAILED") {
      addItem(progressList, transfer.file + " → " + transfer.receiver + ": thất bại (" + transfer.error + ")");
    }
  }
}

function showFiles() {
  const fileList = document.getElementById("files");
  fileList.textContent = "";

  for (const file of lastList.files) {
    addItem(fileList, file);
  }
}

function addItem(list, text) {
  const item = document.createElement("li");
  item.textContent = text;
  list.append(item);
  return item;
}
