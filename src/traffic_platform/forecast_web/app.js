"use strict";
const $ = id => document.getElementById(id);
let token = "", snapshot = null, request = null, generation = 0;
const format = new Intl.NumberFormat("vi-VN", {maximumFractionDigits: 1});
const dateFormat = new Intl.DateTimeFormat("vi-VN", {timeZone: "Asia/Ho_Chi_Minh", dateStyle: "short", timeStyle: "short"});
const clockFormat = new Intl.DateTimeFormat("vi-VN", {timeZone: "Asia/Ho_Chi_Minh", hour: "2-digit", minute: "2-digit"});
const stamp = t => dateFormat.format(new Date(t * 1000));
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
    const option = document.createElement("option"); option.value = key; option.textContent = label; return option;
  }));
  if (rows.some(([key]) => key === selected)) select.value = selected;
}
function logout(message = "") {
  generation++; request?.abort(); token = ""; snapshot = null;
  $("login").hidden = false; $("workspace").hidden = true; $("logout").hidden = true;
  $("token").value = ""; $("login-error").textContent = message;
  $("chart").replaceChildren(); $("data-rows").replaceChildren();
  $("model").replaceChildren(); $("camera").replaceChildren(); $("lineage").textContent = "";
}
async function refresh() {
  if (!token) return;
  const current = ++generation; request?.abort(); request = new AbortController();
  const params = new URLSearchParams();
  if ($("camera").value) params.set("camera_id", $("camera").value);
  if ($("model").value) params.set("deployment_id", $("model").value);
  $("refresh").disabled = true;
  try {
    const response = await fetch(`/dashboard/data?${params}`, {headers: {Authorization: `Bearer ${token}`}, cache: "no-store", signal: request.signal});
    if (current !== generation) return;
    if (response.status === 401) {logout("Mã truy cập không hợp lệ hoặc đã thay đổi."); return;}
    if (!response.ok) throw new Error(`API trả HTTP ${response.status}.`);
    const data = await response.json(); if (current !== generation) return;
    snapshot = data;
    $("login").hidden = true; $("workspace").hidden = false; $("logout").hidden = false;
    $("token").value = "";
    options($("camera"), data.cameras.map(c => [c.camera_id, c.name]), data.camera_id);
    options($("model"), data.models.map(m => [m.deployment_id, m.kind.toUpperCase()]), data.forecast?.deployment_id);
    $("updated").textContent = `Đã lấy dữ liệu lúc ${stamp(Date.parse(data.reported_at) / 1000)} · tự cập nhật 30 giây`;
    render();
  } catch (error) {
    if (current !== generation || error.name === "AbortError") return;
    const message = error.message || "Không kết nối được API.";
    if (!snapshot) $("login-error").textContent = message;
    else {$("notice").className = "notice"; $("notice").textContent = `${message} Đang giữ mẫu dữ liệu ở lần tải thành công trước; hãy kiểm tra thời điểm cập nhật.`;}
  } finally {if (current === generation) $("refresh").disabled = false;}
}
function render() {
  const data = snapshot; if (!data) return;
  const forecast = data.forecast, lead = Number($("horizon").value);
  const actual = data.observations.filter(p => value(p.counts) !== null);
  const last = actual.at(-1), selected = forecast?.points.find(p => p.horizon_minutes === lead);
  $("observed-value").textContent = last ? format.format(value(last.counts)) : "—";
  $("observed-time").textContent = last ? stamp(last.minute_end) : "Không có quan sát trong cửa sổ này";
  $("predicted-label").textContent = `DỰ BÁO +${lead} PHÚT`;
  $("predicted-value").textContent = selected ? format.format(value(selected.counts)) : "—";
  $("predicted-time").textContent = selected ? stamp(selected.timestamp) : "Chưa có dự báo ở horizon này";
  $("quality-value").textContent = data.history_quality ? `${data.history_quality.eligible_minutes}/${data.observations.length}` : "—";
  $("age-value").textContent = forecast ? age(forecast.data_age_seconds) : "—";
  $("origin-time").textContent = forecast ? `Mốc ${stamp(forecast.origin)}` : "Chưa có dữ liệu đầu vào model";
  $("notice").className = forecast && !forecast.stale && !forecast.quality.degraded ? "notice good" : "notice";
  $("notice").textContent = !forecast ? "Chưa có dự báo cho nguồn 28 camera. Dashboard sẽ hiển thị khi model công bố kết quả." : forecast.stale ? `Dữ liệu cũ: dự báo dùng mốc ${stamp(forecast.origin)}, cách hiện tại ${age(forecast.data_age_seconds)}. Hãy đọc các điểm dự báo theo đúng thời gian trên biểu đồ.` : forecast.quality.degraded ? "Dự báo đang suy giảm chất lượng vì dữ liệu thiếu hoặc phút chưa đủ điều kiện. Xem lịch sử và chất lượng trước khi sử dụng." : "Dữ liệu đầu vào đang mới và chất lượng tổng thể đạt điều kiện.";
  $("chart-title").textContent = data.cameras.find(c => c.camera_id === data.camera_id)?.name || data.camera_id;
  $("lineage").textContent = forecast ? `${forecast.kind.toUpperCase()} · detector ${forecast.detector_id.slice(0, 16)} · ${data.camera_id}` : "Nguồn dữ liệu: 28 camera";
  $("chart-description").textContent = data.history_quality ? `${data.history_quality.observed_minutes} phút có quan sát · ${data.history_quality.missing_minutes} phút thiếu · ${data.history_quality.eligible_minutes} phút đủ chất lượng. Lịch sử đọc từ PostgreSQL cùng detector với model.` : "Chưa có chuỗi thời gian để hiển thị.";
  plot(data);
  const rows = data.observations.map(p => [p.minute_end, "Quan sát", value(p.counts), p.missing ? "Thiếu dữ liệu" : p.eligible ? "Đủ điều kiện" : `${p.valid_images} ảnh hợp lệ / ${p.error_images} lỗi; chưa đủ điều kiện`]);
  for (const p of forecast?.points || []) rows.push([p.timestamp, `Dự báo +${p.horizon_minutes}p`, value(p.counts), forecast.quality.degraded ? "Đầu vào suy giảm" : "Đầu vào đạt điều kiện"]);
  $("data-rows").replaceChildren(...rows.map(row => {
    const tr = document.createElement("tr");
    for (const text of [stamp(row[0]), row[1], row[2] === null ? "—" : format.format(row[2]), row[3]]) {const td = document.createElement("td"); td.textContent = text; tr.append(td);}
    return tr;
  }));
}
function plot(data) {
  const host = $("chart"); host.replaceChildren();
  const actual = data.observations.map(p => ({t: p.minute_end, v: value(p.counts), eligible: p.eligible}));
  const predicted = (data.forecast?.points || []).map(p => ({t: p.timestamp, v: value(p.counts)}));
  const finite = [...actual, ...predicted].filter(p => p.v !== null);
  if (!finite.length) {const p = document.createElement("div"); p.className = "empty"; p.textContent = "Chưa có quan sát hoặc dự báo trong cửa sổ này."; host.append(p); return;}
  const width = Math.max(320, host.clientWidth), height = 320, left = 55, right = 22, top = 28, bottom = 42;
  const low = Math.min(...[...actual, ...predicted].map(p => p.t)), high = Math.max(low + 60, ...finite.map(p => p.t));
  const max = Math.max(1, ...finite.map(p => p.v)) * 1.12;
  const x = t => left + (t - low) / (high - low) * (width - left - right);
  const y = v => height - bottom - v / max * (height - top - bottom);
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg"); svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
  function node(tag, attrs, text) {const e = document.createElementNS(svg.namespaceURI, tag); for (const [k,v] of Object.entries(attrs)) e.setAttribute(k, String(v)); if (text !== undefined) e.textContent = text; svg.append(e); return e;}
  if (data.forecast) {const start = x(data.forecast.origin); node("rect", {x: start, y: top, width: width - right - start, height: height - top - bottom, fill: "#426bc9", opacity: .035}); node("line", {x1: start, x2: start, y1: top, y2: height-bottom, stroke: "#94a7b3", "stroke-dasharray": "4 5"}); node("text", {x: Math.min(start + 8, width-130), y: 16, fill: "#647571", "font-size": 11}, "Mốc bắt đầu dự báo");}
  for (let i=0;i<=4;i++) {const v=max*i/4, yy=y(v); node("line", {x1:left,x2:width-right,y1:yy,y2:yy,stroke:"#e5ece7"}); node("text",{x:left-10,y:yy+4,fill:"#647571","font-size":11,"text-anchor":"end"},format.format(v));}
  const ticks = width < 500 ? 3 : 5;
  for (let i=0;i<=ticks;i++) {const t=low+(high-low)*i/ticks; node("text",{x:x(t),y:height-12,fill:"#647571","font-size":11,"text-anchor":"middle"},clockFormat.format(new Date(t*1000)));}
  function line(points,color,dash) {let path="",active=false; for (const p of points) {if (p.v===null) {active=false;continue;} path+=`${active?"L":"M"}${x(p.t).toFixed(2)},${y(p.v).toFixed(2)} `; active=true;} node("path",{d:path,fill:"none",stroke:color,"stroke-width":2.5,...(dash?{"stroke-dasharray":"6 4"}:{})}); for (const p of points.filter(p=>p.v!==null)) {const circle=node("circle",{cx:x(p.t),cy:y(p.v),r:p.eligible===false?3.5:2,fill:p.eligible===false?"#a66a19":color}); const title=document.createElementNS(svg.namespaceURI,"title"); title.textContent=`${stamp(p.t)} · ${format.format(p.v)}${p.eligible===false?" · chưa đủ chất lượng":""}`;circle.append(title);}}
  line(actual,"#177b65",false); line(predicted,"#426bc9",true); host.append(svg);
}
$("login-form").addEventListener("submit", event => {event.preventDefault(); token=$("token").value.trim(); refresh();});
$("logout").addEventListener("click", () => logout()); $("refresh").addEventListener("click", refresh);
for (const id of ["camera","model"]) $(id).addEventListener("change", refresh);
for (const id of ["metric","horizon"]) $(id).addEventListener("change", render);
setInterval(() => {if (token && !document.hidden) refresh();}, 30000);
window.addEventListener("resize", () => {if (snapshot) plot(snapshot);});
