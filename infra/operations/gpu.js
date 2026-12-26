"use strict";
const stamp = value => new Date(value).toLocaleString("vi-VN", {timeZone: "Asia/Ho_Chi_Minh", hour12: false});
async function refresh() {
  try {
    const response = await fetch("status.json", {cache: "no-store"});
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const data = await response.json();
    const worker = data.worker || {};
    const age = (Date.now() - Date.parse(data.fetched_at)) / 1000;
    const heartbeatSeconds = worker.heartbeat_at ? Date.now() / 1000 - worker.heartbeat_at : null;
    const stale = age > 60 || data.state !== "ok" || (heartbeatSeconds !== null && heartbeatSeconds > 20);
    document.getElementById("status").textContent = `${stale ? "⚠ Log chưa cập nhật" : "Đang cập nhật"} · lần lấy log: ${stamp(data.fetched_at)} · tự làm mới mỗi 15 giây`;
    const batch = worker.last_batch;
    const heartbeatAge = worker.heartbeat_at ? (Date.now() / 1000 - worker.heartbeat_at).toFixed(0) : "—";
    const batchAge = worker.last_batch_at ? (Date.now() / 1000 - worker.last_batch_at).toFixed(0) : "—";
    const step = worker.last_progress?.phase;
    const stepAge = worker.last_progress_at ? (Date.now() / 1000 - worker.last_progress_at).toFixed(0) : "—";
    document.getElementById("summary").textContent = data.error || `${worker.worker_id || "GPU"} · trạng thái: ${worker.phase || "chưa rõ"} · heartbeat cách ${heartbeatAge} giây · batch hoàn tất cách ${batchAge} giây${batch ? ` · ${batch.images} ảnh / ${batch.seconds} giây` : ""}${step ? ` · bước hiện tại: ${step} (${stepAge} giây)` : ""}`;
    if (typeof data.log === "string") document.getElementById("log").textContent = data.log || "Chưa có log trong cửa sổ hiện tại.";
  } catch (error) {
    document.getElementById("status").textContent = `Không lấy được log: ${error.message}. Đang giữ kết quả lần trước.`;
  }
}
refresh();
setInterval(() => {if (!document.hidden) refresh();}, 15000);
