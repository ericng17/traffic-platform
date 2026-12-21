"use strict";
const $ = id => document.getElementById(id);
let token = "", snapshot = null, request = null, generation = 0, cameraLimit = 16;
const format = new Intl.NumberFormat("vi-VN", {maximumFractionDigits: 1});
const dateFormat = new Intl.DateTimeFormat("vi-VN", {timeZone: "Asia/Ho_Chi_Minh", dateStyle: "short", timeStyle: "short"});
const clockFormat = new Intl.DateTimeFormat("vi-VN", {timeZone: "Asia/Ho_Chi_Minh", hour: "2-digit", minute: "2-digit"});
const stamp = t => dateFormat.format(new Date(t * 1000));
const vehicleNames = ["Xe hai bánh", "Xe buýt", "Ô tô", "Xe tải"];

function value(counts) {
  if (!counts || counts.length !== 4 || counts.some(v => !Number.isFinite(v))) return null;
  return $("metric").value === "total" ? counts.reduce((a, b) => a + b, 0) : counts[Number($("metric").value)];
}
function age(seconds) {
  if (seconds >= 86400) return `${format.format(seconds / 86400)} ngày`;
  if (seconds >= 3600) return `${format.format(seconds / 3600)} giờ`;
  return `${format.format(seconds / 60)} phút`;
}
function options(select, rows, selected) {
  select.replaceChildren(...rows.map(([key, label]) => {
    const option = document.createElement("option");
    option.value = key;
    option.textContent = label;
    return option;
  }));
  if (rows.some(([key]) => key === selected)) select.value = selected;
}
function notice(title, detail, state = "") {
  $("notice").className = `notice ${state}`;
  $("notice-title").textContent = title;
  $("notice-detail").textContent = detail;
}
function logout(message = "") {
  generation++;
  request?.abort();
  clearPreview();
  token = "";
  snapshot = null;
  cameraLimit = 16;
  $("login").hidden = false;
  $("workspace").hidden = true;
  $("logout").hidden = true;
  $("token").value = "";
  $("login-error").textContent = message;
  $("camera-search").value = "";
  for (const id of ["chart", "data-rows", "model", "camera", "camera-list", "composition", "quality-timeline"]) $(id).replaceChildren();
  $("lineage").textContent = "";
  $("connection").textContent = "28 camera · theo từng phút";
}
function cameraList() {
  if (!snapshot) return;
  const search = $("camera-search").value.trim().toLocaleLowerCase("vi");
  const cameras = snapshot.cameras.filter(camera => `${camera.name} ${camera.camera_id}`.toLocaleLowerCase("vi").includes(search));
  $("camera-count").textContent = `${cameras.length}/${snapshot.cameras.length}`;
  $("camera-list").replaceChildren(...cameras.slice(0, cameraLimit).map(camera => {
    const button = document.createElement("button");
    button.className = "camera-item";
    button.setAttribute("aria-current", String(camera.camera_id === snapshot.camera_id));
    const name = document.createElement("span");
    name.textContent = camera.name;
    const identity = document.createElement("small");
    identity.textContent = camera.camera_id;
    button.append(name, identity);
    button.addEventListener("click", () => {
      $("camera").value = camera.camera_id;
      refresh();
    });
    return button;
  }));
  $("camera-more").hidden = cameras.length <= cameraLimit;
  $("camera-empty").hidden = cameras.length !== 0;
}
async function refresh() {
  if (!token) return;
  const current = ++generation;
  request?.abort();
  request = new AbortController();
  const params = new URLSearchParams({history_minutes: $("history").value});
  if ($("camera").value) params.set("camera_id", $("camera").value);
  if ($("model").value) params.set("deployment_id", $("model").value);
  $("refresh").disabled = true;
  $("login-form").querySelector("button").disabled = true;
  $("connection").textContent = "Đang cập nhật…";
  try {
    const response = await fetch(`/dashboard/data?${params}`, {
      headers: {Authorization: `Bearer ${token}`}, cache: "no-store", signal: request.signal
    });
    if (current !== generation) return;
    if (response.status === 401) {
      logout("Mã truy cập không hợp lệ hoặc đã thay đổi.");
      return;
    }
    if (!response.ok) throw new Error(`Không tải được dữ liệu (HTTP ${response.status}).`);
    const data = await response.json();
    if (current !== generation) return;
    snapshot = data;
    $("login").hidden = true;
    $("workspace").hidden = false;
    $("logout").hidden = false;
    $("token").value = "";
    options($("camera"), data.cameras.map(c => [c.camera_id, c.name]), data.camera_id);
    options($("model"), data.models.map(m => [m.deployment_id, m.kind.toUpperCase()]), data.forecast?.deployment_id);
    if (!data.models.length) options($("model"), [["", "Chưa có model công bố kết quả"]]);
    $("updated").textContent = `Đã cập nhật ${stamp(Date.parse(data.reported_at) / 1000)} · giờ Việt Nam`;
    $("connection").textContent = "Tự cập nhật mỗi 30 giây";
    cameraList();
    render();
    refreshPreview();
  } catch (error) {
    if (current !== generation || error.name === "AbortError") return;
    const message = error.message || "Không kết nối được API.";
    $("connection").textContent = "Mất kết nối dữ liệu";
    if (!snapshot) $("login-error").textContent = message;
    else notice("Không cập nhật được", `${message} Đang hiển thị lần tải thành công trước.`, "error");
  } finally {
    if (current === generation || !token) {
      $("refresh").disabled = false;
      $("login-form").querySelector("button").disabled = false;
    }
  }
}
function composition(selected) {
  $("composition-time").textContent = selected ? `Sau ${selected.horizon_minutes} phút · ${stamp(selected.timestamp)}` : "Chưa có dự báo tại mốc này";
  const counts = selected?.counts;
  const valid = counts?.length === 4 && counts.every(Number.isFinite);
  const total = valid ? counts.reduce((a, b) => a + b, 0) : 0;
  $("composition").replaceChildren(...vehicleNames.map((name, index) => {
    const row = document.createElement("div");
    row.className = "composition-item";
    const line = document.createElement("div");
    const label = document.createElement("span");
    label.textContent = name;
    const number = document.createElement("strong");
    number.textContent = valid ? `${format.format(counts[index])} xe` : "—";
    const bar = document.createElement("progress");
    bar.max = Math.max(total, 1);
    bar.value = valid ? counts[index] : 0;
    bar.setAttribute("aria-label", `${name}: ${number.textContent}`);
    line.append(label, number);
    row.append(line, bar);
    return row;
  }));
}
function render() {
  const data = snapshot;
  if (!data) return;
  const forecast = data.forecast;
  const lead = Number($("horizon").value);
  const last = data.observations.filter(p => value(p.counts) !== null).at(-1);
  const selected = forecast?.points.find(p => p.horizon_minutes === lead);
  const observedValue = last ? value(last.counts) : null;
  const predictedValue = selected ? value(selected.counts) : null;
  const cameraName = data.cameras.find(c => c.camera_id === data.camera_id)?.name || data.camera_id;
  $("location-title").textContent = cameraName;
  $("observed-value").textContent = observedValue === null ? "—" : format.format(observedValue);
  $("observed-time").textContent = last ? `${stamp(last.minute_end)}${last.eligible ? "" : " · chất lượng thấp"}` : "Không có quan sát trong khoảng này";
  $("predicted-label").textContent = `Dự báo sau ${lead} phút`;
  $("predicted-value").textContent = predictedValue === null ? "—" : format.format(predictedValue);
  $("predicted-time").textContent = selected ? stamp(selected.timestamp) : "Chưa có dự báo ở mốc này";
  $("change-value").textContent = "—";
  $("change-detail").textContent = "Cần quan sát và dự báo để đối chiếu";
  if (observedValue !== null && predictedValue !== null) {
    const change = predictedValue - observedValue;
    $("change-value").textContent = `${change > 0 ? "+" : ""}${format.format(change)} xe`;
    $("change-detail").textContent = observedValue > 0
      ? `${change > 0 ? "Tăng" : change < 0 ? "Giảm" : "Không đổi"} ${format.format(Math.abs(change / observedValue * 100))}% so với quan sát gần nhất`
      : "So với quan sát gần nhất có 0 xe";
  }
  for (const button of $("lead-buttons").querySelectorAll("button")) {
    button.setAttribute("aria-pressed", String(Number(button.dataset.lead) === lead));
    button.disabled = !!forecast && !forecast.points.some(p => p.horizon_minutes === Number(button.dataset.lead));
  }
  $("quality-value").textContent = data.history_quality ? `${data.history_quality.eligible_minutes}/${data.observations.length}` : "—";
  $("quality-progress").max = Math.max(1, data.observations.length);
  $("quality-progress").value = data.history_quality?.eligible_minutes || 0;
  $("quality-detail").textContent = data.history_quality
    ? `${data.history_quality.observed_minutes} phút có quan sát · ${data.history_quality.missing_minutes} phút thiếu`
    : "Chưa có chuỗi quan sát";
  $("age-value").textContent = forecast ? age(forecast.data_age_seconds) : "—";
  $("origin-time").textContent = forecast ? `Mốc ${stamp(forecast.origin)}` : "Chưa có mốc dữ liệu";
  if (!forecast) notice("Đang chờ dự báo", "Kết quả sẽ xuất hiện khi model công bố dự báo cho nguồn camera này.");
  else if (forecast.stale) notice("Đang xem dữ liệu lịch sử", `Mốc ${stamp(forecast.origin)} · cách hiện tại ${age(forecast.data_age_seconds)}. Các điểm dự báo thuộc thời gian đó.`);
  else if (forecast.quality.warmup) notice("Đang tích lũy lịch sử ảnh mới", "Chưa đủ 60 phút quan sát mới. Model đang dùng thêm dữ liệu bù từ cấu hình đã học; chất lượng dự báo cần được theo dõi.");
  else if (forecast.quality.degraded) notice("Đầu vào thiếu hoặc chất lượng thấp", "Một số camera thiếu quan sát hoặc phút chưa đủ điều kiện. Hãy xem chất lượng đầu vào trước khi sử dụng.");
  else notice("Dự báo đang cập nhật", "Mốc dữ liệu mới và đầu vào đạt điều kiện.", "good");
  $("chart-title").textContent = `${$("metric").selectedOptions[0].textContent} · lịch sử & dự báo`;
  $("lineage").textContent = forecast ? `${forecast.kind.toUpperCase()} · camera ${data.camera_id} · detector ${forecast.detector_id} · dữ liệu phút PostgreSQL` : "Nguồn dữ liệu: 28 camera";
  $("chart-description").textContent = "Nét liền là quan sát, nét đứt là dự báo. Vùng nền xanh bắt đầu từ mốc dự báo. Điểm vàng có chất lượng quan sát thấp.";
  composition(selected);
  plot(data);
  $("quality-timeline").replaceChildren(...data.observations.map(point => {
    const mark = document.createElement("span");
    mark.className = point.missing ? "missing" : point.eligible ? "valid" : "poor";
    mark.title = `${stamp(point.minute_end)} · ${point.missing ? "Thiếu quan sát" : point.eligible ? "Đủ điều kiện" : "Chất lượng thấp"}`;
    return mark;
  }));
  $("quality-timeline").setAttribute("aria-label", $("quality-detail").textContent);
  $("history-start").textContent = data.observations.length ? stamp(data.observations[0].minute_end) : "Chưa có lịch sử";
  $("history-end").textContent = data.observations.length ? stamp(data.observations.at(-1).minute_end) : "—";
  const rows = data.observations.map(p => [p.minute_end, "Quan sát", value(p.counts), p.missing ? "Thiếu dữ liệu" : p.eligible ? "Đủ điều kiện" : `${p.valid_images} ảnh hợp lệ / ${p.error_images} lỗi · chất lượng thấp`]);
  for (const p of forecast?.points || []) rows.push([p.timestamp, `Dự báo +${p.horizon_minutes} phút`, value(p.counts), forecast.quality.degraded ? "Đầu vào suy giảm" : "Đầu vào đạt điều kiện"]);
  $("data-rows").replaceChildren(...rows.map(row => {
    const tr = document.createElement("tr");
    for (const text of [stamp(row[0]), row[1], row[2] === null ? "—" : format.format(row[2]), row[3]]) {
      const td = document.createElement("td");
      td.textContent = text;
      tr.append(td);
    }
    return tr;
  }));
}
function plot(data) {
  const host = $("chart");
  host.replaceChildren();
  host.onpointermove = null;
  host.onkeydown = null;
  const actual = data.observations.map(p => ({t: p.minute_end, v: value(p.counts), eligible: p.eligible, type: "Quan sát"}));
  const predicted = (data.forecast?.points || []).map(p => ({t: p.timestamp, v: value(p.counts), type: "Dự báo"}));
  const finite = [...actual, ...predicted].filter(p => p.v !== null);
  if (!finite.length) {
    const empty = document.createElement("div");
    empty.className = "empty";
    const title = document.createElement("strong");
    title.textContent = "Chưa có dữ liệu để vẽ biểu đồ";
    const detail = document.createElement("span");
    detail.textContent = "Quan sát và dự báo sẽ hiển thị ở đây khi pipeline có kết quả.";
    empty.append(title, detail);
    host.append(empty);
    $("chart-tooltip").textContent = "Bạn có thể chọn camera khác hoặc cập nhật lại dữ liệu.";
    return;
  }
  const width = Math.max(300, host.clientWidth), height = 320;
  const left = 44, right = 17, top = 30, bottom = 40;
  const all = [...actual, ...predicted];
  const low = Math.min(...all.map(p => p.t));
  const high = Math.max(low + 60, ...all.map(p => p.t));
  const max = Math.max(1, ...finite.map(p => p.v)) * 1.15;
  const x = t => left + (t - low) / (high - low) * (width - left - right);
  const y = v => height - bottom - v / max * (height - top - bottom);
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
  svg.setAttribute("aria-label", "Số xe quan sát và dự báo theo thời gian");
  function node(tag, attrs, text) {
    const element = document.createElementNS(svg.namespaceURI, tag);
    for (const [key, val] of Object.entries(attrs)) element.setAttribute(key, String(val));
    if (text !== undefined) element.textContent = text;
    svg.append(element);
    return element;
  }
  if (data.forecast) {
    const start = x(data.forecast.origin);
    node("rect", {x: start, y: top, width: Math.max(0, width - right - start), height: height - top - bottom, fill: "#edf2ff"});
    node("line", {x1: start, x2: start, y1: top, y2: height - bottom, stroke: "#96a5c8", "stroke-dasharray": "4 5"});
    node("text", {x: Math.min(start + 7, width - 110), y: 16, fill: "#52678c", "font-size": 10}, "Mốc dự báo");
  }
  for (let i = 0; i <= 4; i++) {
    const val = max * i / 4, yy = y(val);
    node("line", {x1: left, x2: width - right, y1: yy, y2: yy, stroke: "#e4eaf0"});
    node("text", {x: left - 8, y: yy + 4, fill: "#647887", "font-size": 10, "text-anchor": "end"}, format.format(val));
  }
  const ticks = width < 500 ? 3 : 5;
  for (let i = 0; i <= ticks; i++) {
    const t = low + (high - low) * i / ticks;
    node("text", {x: x(t), y: height - 12, fill: "#647887", "font-size": 10, "text-anchor": "middle"}, clockFormat.format(new Date(t * 1000)));
  }
  function line(points, color, dashed) {
    let path = "", active = false;
    for (const p of points) {
      if (p.v === null) {active = false; continue;}
      path += `${active ? "L" : "M"}${x(p.t).toFixed(2)},${y(p.v).toFixed(2)} `;
      active = true;
    }
    node("path", {d: path, fill: "none", stroke: color, "stroke-width": 2.5, ...(dashed ? {"stroke-dasharray": "6 4"} : {})});
    for (const p of points.filter(p => p.v !== null)) {
      node("circle", {cx: x(p.t), cy: y(p.v), r: p.eligible === false ? 3 : 1.6, fill: p.eligible === false ? "#ae761c" : color});
    }
  }
  line(actual, "#087d68", false);
  line(predicted, "#355ee8", true);
  const cursor = node("line", {x1: 0, x2: 0, y1: top, y2: height - bottom, stroke: "#687d95", "stroke-dasharray": "3 4"});
  const dot = node("circle", {cx: 0, cy: 0, r: 5, fill: "#355ee8", stroke: "white", "stroke-width": 2});
  let selectedIndex = finite.findIndex(p => p.t === data.forecast?.origin + Number($("horizon").value) * 60);
  if (selectedIndex < 0) selectedIndex = finite.length - 1;
  function inspect(index) {
    selectedIndex = Math.max(0, Math.min(finite.length - 1, index));
    const p = finite[selectedIndex];
    cursor.setAttribute("x1", x(p.t));
    cursor.setAttribute("x2", x(p.t));
    dot.setAttribute("cx", x(p.t));
    dot.setAttribute("cy", y(p.v));
    dot.setAttribute("fill", p.type === "Quan sát" ? "#087d68" : "#355ee8");
    $("chart-tooltip").textContent = `${stamp(p.t)} · ${p.type} · ${format.format(p.v)} xe${p.eligible === false ? " · chất lượng quan sát thấp" : ""}`;
  }
  host.append(svg);
  inspect(selectedIndex);
  host.onpointermove = event => {
    const bounds = svg.getBoundingClientRect();
    const px = (event.clientX - bounds.left) / bounds.width * width;
    let nearest = 0;
    for (let i = 1; i < finite.length; i++) {
      if (Math.abs(x(finite[i].t) - px) < Math.abs(x(finite[nearest].t) - px)) nearest = i;
    }
    inspect(nearest);
  };
  host.onkeydown = event => {
    if (event.key === "ArrowLeft" || event.key === "ArrowRight") {
      event.preventDefault();
      inspect(selectedIndex + (event.key === "ArrowRight" ? 1 : -1));
    }
  };
}
$("login-form").addEventListener("submit", event => {event.preventDefault(); token = $("token").value.trim(); refresh();});
$("logout").addEventListener("click", () => logout());
$("refresh").addEventListener("click", refresh);
for (const id of ["camera", "model", "history"]) $(id).addEventListener("change", refresh);
for (const id of ["metric", "horizon"]) $(id).addEventListener("change", render);
$("camera-search").addEventListener("input", () => {cameraLimit = 16; cameraList();});
$("camera-more").addEventListener("click", () => {cameraLimit += 16; cameraList();});
$("lead-buttons").addEventListener("click", event => {
  const button = event.target.closest("button[data-lead]");
  if (!button || button.disabled) return;
  $("horizon").value = button.dataset.lead;
  render();
});
setInterval(() => {if (token && !document.hidden) refresh();}, 30000);
window.addEventListener("resize", () => {if (snapshot) plot(snapshot);});

let previewMode = "observation", previewSequence = 0, previewRequest = null, fullImageRequest = null;
let previewMetadata = null;
const previewBlobs = new Map();
function clearPreview() {
  previewSequence++;
  previewRequest?.abort();
  fullImageRequest?.abort();
  previewMetadata = null;
  if ($("preview-dialog").open) $("preview-dialog").close();
  for (const id of ["preview-image", "preview-full-image"]) $(id).removeAttribute("src");
  for (const item of previewBlobs.values()) URL.revokeObjectURL(item.url);
  previewBlobs.clear();
  $("preview-open").hidden = true;
  $("preview-placeholder").hidden = false;
  $("preview-placeholder").textContent = "Đang chờ ảnh camera";
  $("preview-time").textContent = "";
}
async function previewBlob(url, signal) {
  const cached = previewBlobs.get(url);
  if (cached && Date.now() - cached.created < 600000) {
    previewBlobs.delete(url);
    previewBlobs.set(url, cached);
    return cached.url;
  }
  if (cached) {
    URL.revokeObjectURL(cached.url);
    previewBlobs.delete(url);
  }
  const credential = token;
  let response;
  for (let attempt = 0; attempt < 3; attempt++) {
    response = await fetch(url, {headers: {Authorization: `Bearer ${credential}`}, signal});
    if (response.ok) break;
    if (![429, 503].includes(response.status) || attempt === 2) {
      throw new Error(`Không tải được ảnh (HTTP ${response.status}).`);
    }
    const header = response.headers.get("Retry-After");
    const seconds = Number(header);
    const delay = header && Number.isFinite(seconds) ? Math.max(0, seconds * 1000)
      : header && Number.isFinite(Date.parse(header)) ? Math.max(0, Date.parse(header) - Date.now())
      : (attempt + 1) * 1000;
    await response.body?.cancel();
    if (signal.aborted) throw new DOMException("Aborted", "AbortError");
    await new Promise((resolve, reject) => {
      const abort = () => {clearTimeout(timer); reject(new DOMException("Aborted", "AbortError"));};
      const timer = setTimeout(() => {signal.removeEventListener("abort", abort); resolve();}, delay);
      signal.addEventListener("abort", abort, {once: true});
    });
  }
  const blob = await response.blob();
  if (!credential || credential !== token || signal.aborted) throw new DOMException("Aborted", "AbortError");
  const objectUrl = URL.createObjectURL(blob);
  previewBlobs.set(url, {url: objectUrl, created: Date.now()});
  while (previewBlobs.size > 8) {
    const oldest = previewBlobs.keys().next().value;
    URL.revokeObjectURL(previewBlobs.get(oldest).url);
    previewBlobs.delete(oldest);
  }
  return objectUrl;
}
async function refreshPreview() {
  if (!snapshot || !token) return;
  const sequence = ++previewSequence;
  previewRequest?.abort();
  fullImageRequest?.abort();
  previewRequest = new AbortController();
  const signal = previewRequest.signal;
  const timeout = setTimeout(() => {if (sequence === previewSequence) previewRequest.abort();}, 25000);
  previewMetadata = null;
  if ($("preview-dialog").open) $("preview-dialog").close();
  $("preview-open").hidden = true;
  $("preview-placeholder").hidden = false;
  $("preview-placeholder").textContent = "Đang tải ảnh…";
  $("preview-time").textContent = "";
  $("preview-context").textContent = previewMode === "observation"
    ? "Một ảnh trong phút quan sát. Số xe trên biểu đồ là trung bình của phút."
    : "Ảnh mới nhất trong index của camera đang chọn.";
  for (const button of $("preview-modes").querySelectorAll("button")) {
    button.setAttribute("aria-pressed", String(button.dataset.previewMode === previewMode));
  }
  const params = new URLSearchParams({camera_id: snapshot.camera_id});
  if (previewMode === "observation") {
    const observed = snapshot.observations.filter(point => value(point.counts) !== null).at(-1);
    const at = observed?.minute_end || snapshot.forecast?.origin;
    if (!at) {
      clearTimeout(timeout);
      $("preview-placeholder").textContent = "Chưa có mốc quan sát. Chọn “Mới nhất” để xem ảnh camera.";
      return;
    }
    params.set("at", at);
  }
  try {
    const response = await fetch(`/dashboard/preview?${params}`, {
      headers: {Authorization: `Bearer ${token}`}, cache: "no-store", signal
    });
    if (!response.ok) throw new Error(`Không lấy được thông tin ảnh (HTTP ${response.status}).`);
    const metadata = await response.json();
    if (sequence !== previewSequence) return;
    if (metadata.state !== "available") {
      $("preview-placeholder").textContent = previewMode === "observation"
        ? "Chưa tìm thấy ảnh trong phút quan sát này. Bạn có thể chọn “Mới nhất”."
        : "Chưa có ảnh được ghi nhận cho camera này.";
      return;
    }
    const url = await previewBlob(metadata.thumbnail_url, signal);
    if (sequence !== previewSequence) return;
    const name = snapshot.cameras.find(camera => camera.camera_id === snapshot.camera_id)?.name || snapshot.camera_id;
    $("preview-image").alt = `${name} · chụp ${stamp(Date.parse(metadata.captured_at) / 1000)}`;
    $("preview-image").src = url;
    $("preview-image").onerror = () => {
      if (sequence !== previewSequence) return;
      $("preview-open").hidden = true;
      $("preview-placeholder").hidden = false;
      $("preview-placeholder").textContent = "Không hiển thị được ảnh. Hãy thử tải lại.";
    };
    $("preview-time").textContent = `Chụp ${stamp(Date.parse(metadata.captured_at) / 1000)} · UTC+7`;
    if (previewMode === "latest" && snapshot.forecast) {
      const captured = Date.parse(metadata.captured_at) / 1000;
      if (captured < snapshot.forecast.origin - 60 || captured >= snapshot.forecast.origin) {
        $("preview-context").textContent = "Ảnh mới nhất khác thời điểm với dự báo đang xem.";
      }
    }
    previewMetadata = metadata;
    $("preview-placeholder").hidden = true;
    $("preview-open").hidden = false;
  } catch (error) {
    if (sequence !== previewSequence) return;
    $("preview-placeholder").textContent = error.name === "AbortError"
      ? "Tải ảnh quá lâu. Bạn có thể thử lại."
      : `${error.message || "Không tải được ảnh."} Hãy thử tải lại.`;
  } finally {
    clearTimeout(timeout);
  }
}
async function expandPreview() {
  if (!previewMetadata) return;
  const metadata = previewMetadata;
  const sequence = previewSequence;
  fullImageRequest?.abort();
  fullImageRequest = new AbortController();
  const controller = fullImageRequest;
  const timeout = setTimeout(() => controller.abort(), 25000);
  $("preview-dialog-title").textContent = $("location-title").textContent;
  $("preview-dialog-time").textContent = $("preview-time").textContent;
  $("preview-full-status").textContent = "Đang tải ảnh lớn…";
  $("preview-full-image").hidden = true;
  $("preview-dialog").showModal();
  try {
    const url = await previewBlob(metadata.full_url, controller.signal);
    if (sequence !== previewSequence || !$("preview-dialog").open) return;
    $("preview-full-image").src = url;
    $("preview-full-image").alt = $("preview-image").alt;
    $("preview-full-image").hidden = false;
    $("preview-full-status").textContent = "";
  } catch (error) {
    if (sequence === previewSequence && $("preview-dialog").open) {
      $("preview-full-status").textContent = "Không tải được ảnh lớn. Đóng cửa sổ và thử lại.";
    }
  } finally {
    clearTimeout(timeout);
  }
}
$("preview-modes").addEventListener("click", event => {
  const button = event.target.closest("button[data-preview-mode]");
  if (!button) return;
  previewMode = button.dataset.previewMode;
  refreshPreview();
});
$("preview-retry").addEventListener("click", refreshPreview);
$("preview-open").addEventListener("click", expandPreview);
$("preview-close").addEventListener("click", () => $("preview-dialog").close());
$("preview-dialog").addEventListener("close", () => {
  fullImageRequest?.abort();
  $("preview-full-image").removeAttribute("src");
});
