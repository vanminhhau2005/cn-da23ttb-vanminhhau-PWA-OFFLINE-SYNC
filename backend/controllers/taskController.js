const db = require("../config/database");

function formatDate(value) {
    if (!value) {
        return null;
    }
    if (value instanceof Date) {
        if (Number.isNaN(value.getTime())) {
            return null;
        }
        const year = value.getFullYear();
        const month = String(value.getMonth() + 1).padStart(2, "0");
        const day = String(value.getDate()).padStart(2, "0");
        return `${year}-${month}-${day}`;
    }

    const text = String(value);
    const isoDate = text.match(/^(\d{4}-\d{2}-\d{2})/);
    if (isoDate) {
        return isoDate[1];
    }

    const parsed = new Date(text);
    if (Number.isNaN(parsed.getTime())) {
        return null;
    }
    const year = parsed.getFullYear();
    const month = String(parsed.getMonth() + 1).padStart(2, "0");
    const day = String(parsed.getDate()).padStart(2, "0");
    return `${year}-${month}-${day}`;
}

function formatTimestamp(value) {
    if (!value) {
        return new Date(0).toISOString();
    }
    const parsed = value instanceof Date ? value : new Date(value);
    return Number.isNaN(parsed.getTime())
        ? new Date(0).toISOString()
        : parsed.toISOString();
}

function normalizeDueDate(value) {
    if (value === null || value === undefined || value === "") {
        return null;
    }
    if (value instanceof Date) {
        if (Number.isNaN(value.getTime())) {
            return null;
        }
        const year = value.getFullYear();
        const month = String(value.getMonth() + 1).padStart(2, "0");
        const day = String(value.getDate()).padStart(2, "0");
        return `${year}-${month}-${day}`;
    }
    if (typeof value !== "string") {
        return null;
    }

    const match = value.match(/^(\d{4})-(\d{2})-(\d{2})(?:$|T)/);
    if (!match) {
        return null;
    }
    const year = Number(match[1]);
    const month = Number(match[2]);
    const day = Number(match[3]);
    const date = new Date(Date.UTC(year, month - 1, day));
    if (date.getUTCFullYear() !== year ||
        date.getUTCMonth() !== month - 1 ||
        date.getUTCDate() !== day) {
        return null;
    }
    return `${match[1]}-${match[2]}-${match[3]}`;
}

function mapTask(row) {
    return {
        clientId: row.client_id,
        content: row.content,
        description: row.description || "",
        completed: Boolean(row.completed),
        category: row.category,
        dueAt: formatDate(row.due_at),
        reminder: Boolean(row.reminder),
        deleted: Boolean(row.deleted),
        version: row.version,
        updatedAt: formatTimestamp(row.updated_at)
    };
}

function mapDeletedTask(clientId, version, deletedAt) {
    return {
        clientId: clientId,
        content: "",
        description: "",
        completed: false,
        category: "Khác",
        dueAt: null,
        reminder: false,
        deleted: true,
        version: version,
        updatedAt: formatTimestamp(deletedAt || new Date())
    };
}

async function list(req, res) {
    try {
        const [rows] = await db.query(
            "SELECT * FROM cong_viec_dong_bo WHERE user_id = ? AND deleted = FALSE ORDER BY updated_at DESC",
            [req.user.id]
        );
        res.json({
            success: true,
            data: { tasks: rows.map(mapTask) }
        });
    } catch (error) {
        console.error("Không thể tải công việc:", error);
        res.status(500).json({
            success: false,
            message: "Không thể tải danh sách công việc."
        });
    }
}

async function remove(req, res) {
    const clientId = req.params.clientId;
    const version = Number((req.body || {}).version);
    if (!/^[A-Za-z0-9_-]{1,64}$/.test(clientId) ||
        !Number.isSafeInteger(version) || version < 0) {
        return res.status(400).json({
            success: false,
            message: "Dữ liệu xóa công việc không hợp lệ."
        });
    }

    let connection;
    try {
        connection = await db.getConnection();
        await connection.beginTransaction();

        const [deletionRows] = await connection.query(
            "SELECT * FROM cong_viec_da_xoa WHERE user_id = ? AND client_id = ? FOR UPDATE",
            [req.user.id, clientId]
        );
        const [rows] = await connection.query(
            "SELECT * FROM cong_viec_dong_bo WHERE user_id = ? AND client_id = ? FOR UPDATE",
            [req.user.id, clientId]
        );
        if (!rows.length) {
            const deletion = deletionRows[0];
            if (!deletion) {
                await connection.query(
                    "INSERT INTO cong_viec_da_xoa (user_id, client_id, version) VALUES (?, ?, ?)",
                    [req.user.id, clientId, Math.max(version + 1, 1)]
                );
            }
            await connection.commit();
            return res.json({
                success: true,
                data: {
                    task: deletion
                        ? mapDeletedTask(deletion.client_id, deletion.version, deletion.deleted_at)
                        : mapDeletedTask(clientId, Math.max(version + 1, 1))
                }
            });
        }

        const currentVersion = Number(rows[0].version);
        if (currentVersion !== version) {
            await connection.rollback();
            return res.status(409).json({
                success: false,
                message: "Công việc đã được thay đổi trên thiết bị khác.",
                current: mapTask(rows[0])
            });
        }

        await connection.query(
            "DELETE FROM cong_viec_dong_bo WHERE user_id = ? AND client_id = ?",
            [req.user.id, clientId]
        );
        const deletedVersion = currentVersion + 1;
        await connection.query(
            `INSERT INTO cong_viec_da_xoa (user_id, client_id, version)
             VALUES (?, ?, ?)
             ON DUPLICATE KEY UPDATE version = VALUES(version), deleted_at = CURRENT_TIMESTAMP`,
            [req.user.id, clientId, deletedVersion]
        );
        await connection.commit();
        res.json({
            success: true,
            data: { task: mapDeletedTask(clientId, deletedVersion) }
        });
    } catch (error) {
        if (connection) {
            await connection.rollback();
        }
        console.error("Không thể xóa công việc:", error);
        res.status(500).json({
            success: false,
            message: "Không thể xóa công việc khỏi máy chủ."
        });
    } finally {
        if (connection) {
            connection.release();
        }
    }
}

async function upsert(req, res) {
    const clientId = req.params.clientId;
    const body = req.body || {};
    const version = body.version === undefined || body.version === null || body.version === ""
        ? 0
        : Number(body.version);
    if (body.deleted) {
        return remove(req, res);
    }
    const content = typeof body.content === "string" ? body.content.trim() : "";
    const description = typeof body.description === "string" ? body.description.trim() : "";
    const category = typeof body.category === "string" ? body.category.trim() : "Cá nhân";
    const dueAt = normalizeDueDate(body.dueAt);

    if (!/^[A-Za-z0-9_-]{1,64}$/.test(clientId) || !content || content.length > 1000 ||
        description.length > 5000 || !category || category.length > 50 ||
        !Number.isSafeInteger(version) || version < 0) {
        return res.status(400).json({
            success: false,
            message: "Dữ liệu công việc không hợp lệ.",
            details: {
                clientIdValid: /^[A-Za-z0-9_-]{1,64}$/.test(clientId),
                contentValid: Boolean(content) && content.length <= 1000,
                descriptionValid: description.length <= 5000,
                categoryValid: Boolean(category) && category.length <= 50,
                versionValid: Number.isSafeInteger(version) && version >= 0
            }
        });
    }

    let connection;
    try {
        connection = await db.getConnection();
        await connection.beginTransaction();
        const [deletionRows] = await connection.query(
            "SELECT * FROM cong_viec_da_xoa WHERE user_id = ? AND client_id = ? FOR UPDATE",
            [req.user.id, clientId]
        );
        const [existingRows] = await connection.query(
            "SELECT * FROM cong_viec_dong_bo WHERE user_id = ? AND client_id = ? FOR UPDATE",
            [req.user.id, clientId]
        );
        const deletion = deletionRows[0];
        const existing = existingRows[0];

        if (deletion && version !== Number(deletion.version)) {
            await connection.rollback();
            return res.status(409).json({
                success: false,
                message: "Công việc đã bị xóa trên một thiết bị khác.",
                current: mapDeletedTask(deletion.client_id, deletion.version, deletion.deleted_at)
            });
        }
        if (deletion && existing) {
            await connection.rollback();
            return res.status(409).json({
                success: false,
                message: "Công việc đã thay đổi trên máy chủ.",
                current: mapTask(existing)
            });
        }
        if (!deletion && !existing && version !== 0) {
            await connection.rollback();
            return res.status(409).json({
                success: false,
                message: "Công việc đã thay đổi trên máy chủ.",
                current: null
            });
        }
        if (existing && Number(existing.version) !== version) {
            await connection.rollback();
            return res.status(409).json({
                success: false,
                message: "Công việc đã được thay đổi trên thiết bị khác.",
                current: mapTask(existing)
            });
        }

        if (deletion) {
            await connection.query(
                "DELETE FROM cong_viec_da_xoa WHERE user_id = ? AND client_id = ?",
                [req.user.id, clientId]
            );
            await connection.query(
                `INSERT INTO cong_viec_dong_bo
                 (user_id, client_id, content, description, completed, category, due_at, reminder, deleted, version)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, FALSE, ?)`,
                [req.user.id, clientId, content, description, Boolean(body.completed), category,
                    dueAt, Boolean(body.reminder), Number(deletion.version) + 1]
            );
        } else if (!existing) {
            await connection.query(
                `INSERT INTO cong_viec_dong_bo
                 (user_id, client_id, content, description, completed, category, due_at, reminder, deleted, version)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, FALSE, 1)`,
                [req.user.id, clientId, content, description, Boolean(body.completed), category, dueAt,
                    Boolean(body.reminder)]
            );
        } else {
            await connection.query(
                `UPDATE cong_viec_dong_bo
                 SET content = ?, description = ?, completed = ?, category = ?, due_at = ?, reminder = ?,
                     deleted = FALSE, version = version + 1, updated_at = CURRENT_TIMESTAMP
                 WHERE user_id = ? AND client_id = ? AND version = ?`,
                [content, description, Boolean(body.completed), category, dueAt, Boolean(body.reminder),
                    req.user.id, clientId, version]
            );
        }
        const [savedRows] = await connection.query(
            "SELECT * FROM cong_viec_dong_bo WHERE user_id = ? AND client_id = ?",
            [req.user.id, clientId]
        );
        await connection.commit();
        res.json({ success: true, data: { task: mapTask(savedRows[0]) } });
    } catch (error) {
        if (connection) {
            await connection.rollback();
        }
        if (error.code === "ER_DUP_ENTRY") {
            return res.status(409).json({
                success: false,
                message: "Công việc đã được tạo trên thiết bị khác.",
                current: null
            });
        }
        console.error("Không thể lưu công việc:", error);
        res.status(500).json({
            success: false,
            message: "Không thể lưu công việc lên máy chủ."
        });
    } finally {
        if (connection) {
            connection.release();
        }
    }
}

module.exports = { list, upsert, remove };
