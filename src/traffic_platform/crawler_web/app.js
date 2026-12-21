'use strict';
const $ = id => document.getElementById(id);
const basePath = new URL('.', window.location.href).pathname.replace(/\/$/, '');
const stateNames = {captured:'Chờ upload', uploaded:'Chờ metadata', accepted:'Đã vào hệ thống', quarantined:'Cần kiểm tra', writing:'Đang lưu', planned:'Đang chụp', unchanged:'Ảnh không đổi', fetch_error:'Lỗi lấy ảnh', missed:'Lỡ lượt', backpressure:'Spool đầy'};
const errors = new Set(['fetch_error', 'missed', 'backpressure', 'quarantined']);
let token = '', snapshot = null, timer = null, loading = false, generation = 0, detailCamera = null, nextHistory = null;
const urls = new Map();
const number = value => new Intl.NumberFormat('vi-VN').format(value || 0);
const date = value => value ? new Date(typeof value === 'number' ? value * 1000 : value).toLocaleString('vi-VN', {timeZone:'Asia/Ho_Chi_Minh', hour12:false}) : 'Chưa có ảnh';
const age = value => { const seconds = Math.max(0, (Date.now() - new Date(value).getTime()) / 1000); return seconds < 60 ? `${Math.floor(seconds)} giây trước` : seconds < 3600 ? `${Math.floor(seconds/60)} phút trước` : `${Math.floor(seconds/3600)} giờ trước`; };
const bytes = value => `${((value || 0) / 1024 / 1024).toLocaleString('vi-VN', {maximumFractionDigits:1})} MB`;
function node(tag, className, text) { const element = document.createElement(tag); if (className) element.className = className; if (text !== undefined) element.textContent = text; return element; }
async function api(path, image = false) {
  const response = await fetch(basePath + path, {headers:{Authorization:`Bearer ${token}`}, cache:image?'default':'no-store'});
  if (!response.ok) { let detail = 'Không kết nối được với trình theo dõi.'; try { detail = (await response.json()).detail || detail; } catch {} const error = new Error(detail); error.status = response.status; throw error; }
  return image ? response.blob() : response.json();
}
function forgetImages() { for (const url of urls.values()) URL.revokeObjectURL(url); urls.clear(); }
async function loadImage(photo, image, gen) {
  const message = photo.querySelector('.image-message');
  try {
    let url = urls.get(image.image_id);
    if (!url) { const blob = await api(image.preview_url, true); if (gen !== generation) return; url = URL.createObjectURL(blob); urls.set(image.image_id, url); }
    if (gen !== generation || !photo.isConnected) return;
    const img = node('img'); img.alt = `Ảnh camera ${image.camera_id}, chụp ${date(image.captured_at)}`; img.src = url;
    img.onload = () => message.remove(); img.onerror = () => { message.textContent = 'Trình duyệt không đọc được ảnh.'; message.classList.add('failed'); };
    photo.prepend(img);
  } catch (error) { if (gen === generation && photo.isConnected) { message.textContent = error.message; message.classList.add('failed'); } }
}
function card(camera, index, image = camera.latest_image, history = false) {
  const card = node('article', 'camera-card');
  const photo = node('button', 'photo'); photo.type = 'button'; photo.setAttribute('aria-label', `Xem lịch sử camera ${camera.camera_id}`);
  photo.append(node('span', 'image-message', image ? 'Đang tải ảnh đã crawl…' : 'Chưa có ảnh được lưu'));
  photo.append(node('span', 'camera-number', `CAM ${String(index + 1).padStart(2, '0')}`));
  if (image) photo.append(node('span', 'image-age', age(image.captured_at)));
  const info = node('div', 'camera-info'), line = node('div', 'camera-line'), name = node('span', 'camera-name', camera.camera_id);
  name.title = camera.camera_id; line.append(name);
  const state = image?.state || camera.latest_attempt?.state;
  const type = state === 'accepted' ? '' : errors.has(state) ? 'error' : ['captured', 'uploaded', 'writing'].includes(state) ? 'pending' : 'muted';
  line.append(node('span', `badge ${type}`, stateNames[state] || 'Chưa chạy'));
  info.append(line, node('div', 'camera-time', image ? `Chụp ${date(image.captured_at)}` : 'Chưa có thời điểm chụp'));
  const attempt = camera.latest_attempt;
  const footer = node('div', `attempt ${!history && errors.has(attempt?.state) ? 'error' : ''}`);
  footer.append(node('span', '', history ? `SHA256 ${image.sha256.slice(0, 16)}…` : attempt ? `Lượt mới: ${stateNames[attempt.state] || attempt.state}${attempt.error ? ' · ' + attempt.error : ''}` : 'Chờ lượt đầu tiên'));
  if (!history) { const button = node('button', 'history-link', 'Lịch sử ↗'); button.type = 'button'; button.onclick = () => openHistory(camera.camera_id); footer.append(button); }
  info.append(footer); card.append(photo, info);
  photo.onclick = () => { if (!history) openHistory(camera.camera_id); };
  if (image) imageQueue.push({photo, image, gen:generation});
  return card;
}
let imageQueue = [], imageWorkers = 0;
function drainImages() {
  while (imageWorkers < 2 && imageQueue.length) {
    const job = imageQueue.shift();
    if (job.gen !== generation || !job.photo.isConnected) continue;
    imageWorkers++;
    loadImage(job.photo, job.image, job.gen).finally(() => { imageWorkers--; drainImages(); });
  }
}
function renderCameras() {
  if (!snapshot) return;
  const search = $('search').value.trim().toLowerCase(), filter = $('filter').value;
  const cameras = snapshot.cameras.filter(camera => camera.camera_id.toLowerCase().includes(search) && (filter === 'all' || filter === 'image' && camera.latest_image || filter === 'error' && errors.has(camera.latest_attempt?.state) || filter === 'pending' && ['captured', 'uploaded', 'quarantined'].includes(camera.latest_image?.state)));
  $('camera-grid').replaceChildren(...cameras.map(camera => card(camera, snapshot.cameras.indexOf(camera))));
  $('visible-count').textContent = cameras.length; $('empty').hidden = cameras.length !== 0;
  drainImages();
}
function renderStatus(data) {
  snapshot = data;
  const counts = Object.fromEntries(data.states.map(row => [row.state, row.images]));
  $('cadence').textContent = `${data.camera_count} camera / chu kỳ ${data.capture_interval_seconds} giây`;
  $('camera-count').textContent = data.cameras.filter(camera => camera.latest_image).length;
  $('camera-total').textContent = `/ ${data.camera_count} camera`;
  $('capture-count').textContent = number(['captured', 'uploaded', 'accepted', 'quarantined'].reduce((total, state) => total + (counts[state] || 0), 0));
  $('accepted-count').textContent = number(counts.accepted);
  $('pending-count').textContent = number(data.pending.images); $('pending-size').textContent = bytes(data.pending.bytes);
  $('pending-age').textContent = data.pending.oldest_slot ? `Ảnh chờ lâu nhất: ${age(new Date(data.pending.oldest_slot * 1000).toISOString())}` : 'Không có ảnh đang chờ';
  $('connection').textContent = data.stale ? 'Lịch chụp chưa cập nhật' : 'Đang cập nhật · 15 giây'; $('connection').classList.toggle('stale', data.stale);
  const messages = [];
  if (data.stale) messages.push('Ledger chưa có lượt chụp mới. Kiểm tra crawler có đang chạy hay không.');
  for (const pause of data.pauses) messages.push(`${pause.stage === 'captured' ? 'Upload Bucket' : 'Gửi metadata'} đang retry: ${pause.error}. Ảnh pending vẫn được giữ trong spool.`);
  const without = data.cameras.filter(camera => !camera.latest_image).length;
  if (without) messages.push(`${without} camera chưa có ảnh được lưu trong lịch sử hiện có.`);
  $('notice').textContent = messages.join(' '); $('notice').hidden = !messages.length;
  $('updated').textContent = `Đối soát ledger lúc ${date(data.reported_at)} · tự làm mới mỗi 15 giây`;
  const retained = new Set(data.cameras.map(camera => camera.latest_image?.image_id));
  if (!$('detail').open) for (const [id, url] of urls) if (!retained.has(id)) { URL.revokeObjectURL(url); urls.delete(id); }
  renderCameras();
}
async function refresh() {
  if (loading || !token) return;
  loading = true; const gen = generation; $('refresh').disabled = true;
  try { const data = await api('/api/status'); if (gen === generation) renderStatus(data); }
  catch (error) { if (gen === generation) { $('connection').textContent = 'Mất kết nối'; $('connection').classList.add('stale'); $('notice').hidden = false; $('notice').textContent = `${error.message} Đang giữ dữ liệu lần cập nhật trước.`; if (error.status === 401) logout(error.message); } }
  finally { loading = false; $('refresh').disabled = false; }
}
async function openHistory(cameraId) {
  detailCamera = cameraId; nextHistory = null; $('history').replaceChildren(); $('history-error').textContent = ''; $('detail-title').textContent = cameraId; $('more-history').hidden = true;
  if (!$('detail').open) $('detail').showModal();
  await historyPage();
}
async function historyPage() {
  const camera = detailCamera, gen = generation, cursor = nextHistory;
  $('more-history').disabled = true;
  try {
    const data = await api(`/api/cameras/${encodeURIComponent(camera)}/images?limit=12${cursor === null ? '' : '&before_slot=' + cursor}`);
    if (camera !== detailCamera || gen !== generation || !$('detail').open) return;
    if (!data.items.length && cursor === null) $('history-error').textContent = 'Camera này chưa có ảnh được lưu.';
    for (const image of data.items) $('history').append(card({camera_id:camera}, snapshot.cameras.findIndex(item => item.camera_id === camera), image, true));
    nextHistory = data.next_before_slot; $('more-history').hidden = nextHistory === null; drainImages();
  } catch (error) { if (camera === detailCamera && gen === generation) $('history-error').textContent = error.message; }
  finally { $('more-history').disabled = false; }
}
function logout(message = '') {
  generation++; token = ''; snapshot = null; imageQueue = []; clearInterval(timer); forgetImages(); $('detail').close(); detailCamera = null;
  $('camera-grid').replaceChildren(); $('history').replaceChildren(); $('dashboard').hidden = true; $('login').hidden = false; $('token').value = ''; $('login-error').textContent = message;
}
$('login-form').addEventListener('submit', async event => {
  event.preventDefault(); const button = event.submitter; button.disabled = true; $('login-error').textContent = ''; token = $('token').value.trim(); const gen = ++generation;
  try { const data = await api('/api/status'); if (gen !== generation) return; $('token').value = ''; $('login').hidden = true; $('dashboard').hidden = false; renderStatus(data); clearInterval(timer); timer = setInterval(refresh, 15000); }
  catch (error) { token = ''; $('login-error').textContent = error.message; }
  finally { button.disabled = false; }
});
$('refresh').onclick = refresh; $('logout').onclick = () => logout(); $('search').oninput = renderCameras; $('filter').onchange = renderCameras;
$('close-detail').onclick = () => $('detail').close(); $('more-history').onclick = historyPage;
$('detail').addEventListener('close', () => { detailCamera = null; $('history').replaceChildren(); if (snapshot) renderStatus(snapshot); });
window.addEventListener('pagehide', forgetImages);
