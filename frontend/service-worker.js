const CACHE_NAME = "pwa-quan-ly-v109-green-logo";
const LOCAL_DB_NAME = "PWA_QuanLy";
const LOCAL_DB_VERSION = 3;
const BACKGROUND_SYNC_TAG = "pwa-task-sync";
const SYNC_LOCK_LEASE_MS = 60 * 1000;

const FILES_TO_CACHE = [
    "./",
    "./index.html",
    "./login.html",
    "./add.html",
    "./tasks.html",
    "./sync.html",
    "./css/style.css",
    "./vendor/bootstrap.min.css",
    "./js/core.js",
    "./js/storage.js",
    "./manifest.json?v=4",
    "./images/icon.svg?v=3",
    "./images/app-icon-teal-192.png?v=3",
    "./images/app-icon-teal-512.png?v=3"
];

self.addEventListener("install", function (event) {
    event.waitUntil(
        caches.open(CACHE_NAME)
            .then(function (cache) {
                return cache.addAll(FILES_TO_CACHE);
            })
    );

    self.skipWaiting();
});

self.addEventListener("activate", function (event) {
    event.waitUntil(
        caches.keys().then(function (cacheNames) {
            return Promise.all(
                cacheNames
                    .filter(function (name) {
                        return name.indexOf("pwa-quan-ly-") === 0 && name !== CACHE_NAME;
                    })
                    .map(function (name) {
                        return caches.delete(name);
                    })
            );
        })
    );

    self.clients.claim();
});

self.addEventListener("sync", function (event) {
    if (event.tag === BACKGROUND_SYNC_TAG) {
        event.waitUntil(syncPendingTasks());
    }
});

self.addEventListener("fetch", function (event) {
    if (event.request.method !== "GET" ||
        new URL(event.request.url).origin !== self.location.origin) {
        return;
    }

    event.respondWith(
        fetch(event.request).then(function (networkResponse) {
            if (networkResponse.ok) {
                const responseCopy = networkResponse.clone();
                caches.open(CACHE_NAME).then(function (cache) {
                    cache.put(event.request, responseCopy);
                });
            }
            return networkResponse;
        }).catch(function () {
            return caches.match(event.request).then(function (response) {
                if (response) return response;
                if (event.request.mode === "navigate") {
                    return caches.match("./index.html");
                }
                return Response.error();
            });
        })
    );
});

function openLocalDb() {
    return new Promise(function (resolve, reject) {
        const request = indexedDB.open(LOCAL_DB_NAME, LOCAL_DB_VERSION);
        request.onupgradeneeded = function () {
            const database = request.result;
            if (!database.objectStoreNames.contains("congViec")) {
                database.createObjectStore("congViec", { keyPath: "id" });
            }
            if (!database.objectStoreNames.contains("syncQueue")) {
                database.createObjectStore("syncQueue", { keyPath: "id" });
            }
            if (!database.objectStoreNames.contains("syncState")) {
                database.createObjectStore("syncState", { keyPath: "id" });
            }
        };
        request.onsuccess = function () {
            resolve(request.result);
        };
        request.onerror = function () {
            reject(request.error || new Error("Không thể mở dữ liệu đồng bộ nền."));
        };
    });
}

async function readStore(storeName, key) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const request = database.transaction(storeName, "readonly")
            .objectStore(storeName).get(key);
        request.onsuccess = function () {
            resolve(request.result);
        };
        request.onerror = function () {
            reject(request.error || new Error("Không thể đọc dữ liệu đồng bộ nền."));
        };
    });
}

async function readAllFromStore(storeName) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const request = database.transaction(storeName, "readonly")
            .objectStore(storeName).getAll();
        request.onsuccess = function () {
            resolve(request.result);
        };
        request.onerror = function () {
            reject(request.error || new Error("Không thể đọc hàng đợi đồng bộ."));
        };
    });
}

async function writeStore(storeName, value) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction(storeName, "readwrite");
        transaction.objectStore(storeName).put(value);
        transaction.oncomplete = resolve;
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể lưu kết quả đồng bộ nền."));
        };
        transaction.onabort = function () {
            reject(transaction.error || new Error("Không thể lưu kết quả đồng bộ nền."));
        };
    });
}

async function deleteQueueEntry(id) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction("syncQueue", "readwrite");
        transaction.objectStore("syncQueue").delete(id);
        transaction.oncomplete = resolve;
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể cập nhật hàng đợi đồng bộ."));
        };
    });
}

async function finalizeSyncResult(expectedTask, expectedEntry, syncedTask) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction(["congViec", "syncQueue"], "readwrite");
        const taskStore = transaction.objectStore("congViec");
        const queueStore = transaction.objectStore("syncQueue");
        const taskRequest = taskStore.get(expectedTask.id);
        const entryRequest = queueStore.get(expectedEntry.id);
        let finalized = false;

        function tryFinalize() {
            if (taskRequest.readyState !== "done" || entryRequest.readyState !== "done") return;
            const currentEntry = entryRequest.result;
            if (JSON.stringify(taskRequest.result) !== JSON.stringify(expectedTask) ||
                !currentEntry ||
                currentEntry.ownerId !== expectedEntry.ownerId ||
                currentEntry.action !== expectedEntry.action ||
                currentEntry.queuedAt !== expectedEntry.queuedAt) {
                return;
            }
            taskStore.put(syncedTask);
            queueStore.delete(expectedEntry.id);
            finalized = true;
        }

        taskRequest.onsuccess = tryFinalize;
        entryRequest.onsuccess = tryFinalize;
        transaction.oncomplete = function () {
            resolve(finalized);
        };
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể hoàn tất đồng bộ nền."));
        };
        transaction.onabort = function () {
            reject(transaction.error || new Error("Không thể hoàn tất đồng bộ nền."));
        };
    });
}

async function saveSyncConflict(expectedTask, expectedEntry, conflict) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction(["congViec", "syncQueue"], "readwrite");
        const taskStore = transaction.objectStore("congViec");
        const entryStore = transaction.objectStore("syncQueue");
        const taskRequest = taskStore.get(expectedTask.id);
        const entryRequest = entryStore.get(expectedEntry.id);
        let saved = false;

        function trySaveConflict() {
            if (taskRequest.readyState !== "done" || entryRequest.readyState !== "done") return;
            const currentEntry = entryRequest.result;
            if (JSON.stringify(taskRequest.result) !== JSON.stringify(expectedTask) ||
                !currentEntry ||
                currentEntry.ownerId !== expectedEntry.ownerId ||
                currentEntry.action !== expectedEntry.action ||
                currentEntry.queuedAt !== expectedEntry.queuedAt) {
                return;
            }
            const currentTask = taskRequest.result;
            currentTask.conflict = conflict;
            taskStore.put(currentTask);
            saved = true;
        }

        taskRequest.onsuccess = trySaveConflict;
        entryRequest.onsuccess = trySaveConflict;
        transaction.oncomplete = function () {
            resolve(saved);
        };
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể lưu xung đột đồng bộ nền."));
        };
        transaction.onabort = function () {
            reject(transaction.error || new Error("Không thể lưu xung đột đồng bộ nền."));
        };
    });
}

async function reconcileRemoteTask(expectedTask, expectedEntry, remoteTask, isConflict) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction(["congViec", "syncQueue"], "readwrite");
        const taskStore = transaction.objectStore("congViec");
        const queueStore = transaction.objectStore("syncQueue");
        const taskRequest = taskStore.get(remoteTask.id);
        const entryRequest = queueStore.get(remoteTask.id);
        let reconciled = false;

        function tryReconcile() {
            if (taskRequest.readyState !== "done" || entryRequest.readyState !== "done") return;
            const currentTask = taskRequest.result;
            const currentEntry = entryRequest.result;
            if (expectedTask) {
                if (JSON.stringify(currentTask) !== JSON.stringify(expectedTask)) return;
            } else if (currentTask || currentEntry) {
                return;
            }

            if (isConflict) {
                if (!expectedEntry || !currentEntry ||
                    currentEntry.ownerId !== expectedEntry.ownerId ||
                    currentEntry.action !== expectedEntry.action ||
                    currentEntry.queuedAt !== expectedEntry.queuedAt) {
                    return;
                }
                currentTask.conflict = remoteTask;
                taskStore.put(currentTask);
            } else {
                if (currentEntry || (currentTask && (currentTask.dirty || currentTask.conflict))) return;
                taskStore.put(remoteTask);
            }
            reconciled = true;
        }

        taskRequest.onsuccess = tryReconcile;
        entryRequest.onsuccess = tryReconcile;
        transaction.oncomplete = function () {
            resolve(reconciled);
        };
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể cập nhật công việc nền từ máy chủ."));
        };
        transaction.onabort = function () {
            reject(transaction.error || new Error("Không thể cập nhật công việc nền từ máy chủ."));
        };
    });
}

async function removeMissingRemoteTask(expectedTask) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction(["congViec", "syncQueue"], "readwrite");
        const taskStore = transaction.objectStore("congViec");
        const entryStore = transaction.objectStore("syncQueue");
        const taskRequest = taskStore.get(expectedTask.id);
        const entryRequest = entryStore.get(expectedTask.id);
        let removed = false;

        function tryRemove() {
            if (taskRequest.readyState !== "done" || entryRequest.readyState !== "done") return;
            const currentTask = taskRequest.result;
            if (JSON.stringify(currentTask) !== JSON.stringify(expectedTask) ||
                entryRequest.result || currentTask.dirty || currentTask.conflict) {
                return;
            }
            taskStore.delete(expectedTask.id);
            removed = true;
        }

        taskRequest.onsuccess = tryRemove;
        entryRequest.onsuccess = tryRemove;
        transaction.oncomplete = function () {
            resolve(removed);
        };
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể xóa công việc đã xóa trên máy chủ."));
        };
        transaction.onabort = function () {
            reject(transaction.error || new Error("Không thể xóa công việc đã xóa trên máy chủ."));
        };
    });
}

async function deleteLocalTask(task, ownerId) {
    if (!task || task.ownerId !== ownerId) {
        return;
    }
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction(["congViec", "syncQueue"], "readwrite");
        transaction.objectStore("congViec").delete(task.id);
        transaction.objectStore("syncQueue").delete(task.id);
        transaction.oncomplete = resolve;
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể xóa công việc đã xóa khỏi thiết bị."));
        };
        transaction.onabort = function () {
            reject(transaction.error || new Error("Không thể xóa công việc đã xóa khỏi thiết bị."));
        };
    });
}

async function updateQueueError(entry, message) {
    await writeStore("syncQueue", Object.assign({}, entry, {
        lastError: message,
        lastAttemptAt: Date.now()
    }));
}

async function acquireSyncLock(owner) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction("syncState", "readwrite");
        const store = transaction.objectStore("syncState");
        const request = store.get("lock");
        let acquired = false;
        request.onsuccess = function () {
            const lock = request.result;
            const staleLegacyLock = lock && !Number.isFinite(lock.heartbeatAt);
            if (!lock || lock.expiresAt <= Date.now() || staleLegacyLock) {
                store.put({
                    id: "lock",
                    owner: owner,
                    expiresAt: Date.now() + SYNC_LOCK_LEASE_MS,
                    heartbeatAt: Date.now()
                });
                acquired = true;
            }
        };
        transaction.oncomplete = function () {
            resolve(acquired);
        };
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể khóa tiến trình đồng bộ nền."));
        };
        transaction.onabort = function () {
            reject(transaction.error || new Error("Không thể khóa tiến trình đồng bộ nền."));
        };
    });
}

async function renewSyncLock(owner) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction("syncState", "readwrite");
        const store = transaction.objectStore("syncState");
        const request = store.get("lock");
        let renewed = false;
        request.onsuccess = function () {
            const lock = request.result;
            if (lock && lock.owner === owner) {
                const now = Date.now();
                store.put({
                    id: "lock",
                    owner: owner,
                    expiresAt: now + SYNC_LOCK_LEASE_MS,
                    heartbeatAt: now
                });
                renewed = true;
            }
        };
        transaction.oncomplete = function () {
            resolve(renewed);
        };
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể gia hạn khóa đồng bộ nền."));
        };
        transaction.onabort = function () {
            reject(transaction.error || new Error("Không thể gia hạn khóa đồng bộ nền."));
        };
    });
}

async function releaseSyncLock(owner) {
    const database = await openLocalDb();
    return new Promise(function (resolve, reject) {
        const transaction = database.transaction("syncState", "readwrite");
        const store = transaction.objectStore("syncState");
        const request = store.get("lock");
        request.onsuccess = function () {
            if (request.result && request.result.owner === owner) {
                store.delete("lock");
            }
        };
        transaction.oncomplete = resolve;
        transaction.onerror = function () {
            reject(transaction.error || new Error("Không thể mở khóa đồng bộ nền."));
        };
    });
}

function apiBase() {
    return self.location.protocol + "//" + self.location.hostname + ":3000/api";
}

async function apiRequest(path, token, options) {
    const requestOptions = Object.assign({}, options || {});
    requestOptions.headers = Object.assign({}, requestOptions.headers || {}, {
        Authorization: "Bearer " + token
    });
    if (requestOptions.body) {
        requestOptions.headers["Content-Type"] = "application/json";
    }
    const controller = new AbortController();
    const timeout = setTimeout(function () {
        controller.abort();
    }, 20000);
    requestOptions.signal = controller.signal;
    try {
        const response = await fetch(apiBase() + path, requestOptions);
        const result = await response.json().catch(function () {
            return {};
        });
        return { response: response, data: result };
    } catch (error) {
        if (error.name === "AbortError") {
            throw new Error("Máy chủ không phản hồi sau 20 giây.");
        }
        throw error;
    } finally {
        clearTimeout(timeout);
    }
}

function taskFromServer(remote, ownerId, localId) {
    return {
        id: localId === undefined ? remote.clientId : localId,
        ownerId: String(ownerId),
        noiDung: remote.content,
        description: remote.description || "",
        hoanThanh: remote.completed,
        category: remote.category,
        dueAt: remote.dueAt,
        reminder: remote.reminder,
        deleted: remote.deleted,
        serverVersion: remote.version,
        dirty: false,
        updatedAt: remote.updatedAt || new Date().toISOString()
    };
}

function taskDeletedOnServer(ownerId, localId) {
    return {
        id: localId,
        ownerId: String(ownerId),
        noiDung: "",
        description: "",
        hoanThanh: false,
        category: "Khác",
        dueAt: null,
        reminder: false,
        deleted: true,
        serverVersion: 0,
        dirty: false,
        updatedAt: new Date().toISOString()
    };
}

function apiTask(task) {
    const version = Number(task.serverVersion);
    const category = typeof task.category === "string" ? task.category.trim() : "";
    return {
        content: typeof task.noiDung === "string" ? task.noiDung.trim() : "",
        description: typeof task.description === "string" ? task.description.trim() : "",
        completed: Boolean(task.hoanThanh),
        category: category && category.length <= 50 ? category : "Khác",
        dueAt: task.dueAt || null,
        reminder: Boolean(task.reminder),
        deleted: Boolean(task.deleted),
        version: Number.isSafeInteger(version) && version >= 0 ? version : 0
    };
}

async function broadcastSyncComplete() {
    const clients = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
    clients.forEach(function (client) {
        client.postMessage({ type: "BACKGROUND_SYNC_COMPLETE" });
    });
}

async function syncPendingTasks() {
    const owner = "worker-" + Date.now() + "-" + Math.random().toString(16).slice(2);
    let lockAcquired = false;
    let lockHeartbeat;
    try {
        lockAcquired = await acquireSyncLock(owner);
        if (!lockAcquired) {
            return;
        }
        lockHeartbeat = setInterval(function () {
            renewSyncLock(owner).catch(function (error) {
                console.error("Không thể gia hạn khóa đồng bộ nền:", error);
            });
        }, 15000);

        const session = await readStore("syncState", "session");
        if (!session || !session.token || !session.ownerId) {
            return;
        }
        const ownerId = String(session.ownerId);
        const queue = (await readAllFromStore("syncQueue")).filter(function (entry) {
            return entry.ownerId === ownerId;
        });

        for (const entry of queue) {
            const task = await readStore("congViec", entry.id);
            if (!task || task.ownerId !== ownerId) {
                await deleteQueueEntry(entry.id);
                continue;
            }
            const result = task.deleted
                ? await apiRequest("/tasks/" + encodeURIComponent(task.id), session.token, {
                    method: "DELETE",
                    body: JSON.stringify({ version: Number(task.serverVersion) || 0 })
                })
                : await apiRequest("/tasks/" + encodeURIComponent(task.id), session.token, {
                    method: "PUT",
                    body: JSON.stringify(apiTask(task))
                });
            if (result.response.status === 409 &&
                Object.prototype.hasOwnProperty.call(result.data, "current")) {
                const conflict = result.data.current
                    ? taskFromServer(result.data.current, ownerId)
                    : taskDeletedOnServer(ownerId, task.id);
                await saveSyncConflict(task, entry, conflict);
                continue;
            }
            if (result.response.status === 400) {
                await updateQueueError(entry, result.data.message || "Dữ liệu công việc không hợp lệ.");
                continue;
            }
            if (result.response.status === 401) {
                return;
            }
            if (!result.response.ok) {
                throw new Error(result.data.message || "Máy chủ chưa thể đồng bộ công việc.");
            }

            await finalizeSyncResult(
                task,
                entry,
                taskFromServer(result.data.data.task, ownerId, task.id)
            );
        }

        const listResult = await apiRequest("/tasks", session.token);
        if (listResult.response.status === 401) {
            return;
        }
        if (!listResult.response.ok) {
            throw new Error(listResult.data.message || "Không thể tải công việc từ máy chủ.");
        }
        const localTasks = (await readAllFromStore("congViec")).filter(function (task) {
            return task.ownerId === ownerId;
        });
        const currentQueue = (await readAllFromStore("syncQueue")).filter(function (entry) {
            return entry.ownerId === ownerId;
        });
        const queueById = new Map(currentQueue.map(function (entry) {
            return [String(entry.id), entry];
        }));
        const remoteIds = new Set(listResult.data.data.tasks.map(function (remote) {
            return String(remote.clientId);
        }));
        for (const remote of listResult.data.data.tasks) {
            const local = localTasks.find(function (task) {
                return String(task.id) === String(remote.clientId);
            });
            const remoteTask = taskFromServer(remote, ownerId, local && local.id);
            if (!local) {
                await reconcileRemoteTask(null, null, remoteTask, false);
            } else if (!local.dirty &&
                (remote.version !== local.serverVersion || remote.updatedAt !== local.updatedAt)) {
                await reconcileRemoteTask(local, queueById.get(String(local.id)), remoteTask, false);
            } else if (local.dirty && remote.version > (local.serverVersion || 0)) {
                await reconcileRemoteTask(
                    local,
                    queueById.get(String(local.id)),
                    remoteTask,
                    true
                );
            }
        }
        for (const local of localTasks) {
            if (!remoteIds.has(String(local.id)) && !local.dirty && !local.conflict) {
                await removeMissingRemoteTask(local);
            }
        }
        await broadcastSyncComplete();
    } finally {
        if (lockHeartbeat) {
            clearInterval(lockHeartbeat);
        }
        if (lockAcquired) {
            await releaseSyncLock(owner);
        }
    }
}
