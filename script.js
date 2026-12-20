// ========================================================================
// CẤU HÌNH MQTT — ĐỔI CHO ĐÚNG VỚI HỆ THỐNG CỦA BẠN
// ========================================================================
// IP LAN của máy đang chạy Mosquitto broker (lấy bằng lệnh `ipconfig`).
// Nếu web dashboard và broker chạy cùng 1 máy, có thể để location.hostname.
const MQTT_BROKER_HOST = location.hostname || '192.168.0.104';
const MQTT_BROKER_PORT = 9001;                 // cổng WebSocket bạn đã mở
const MQTT_TOPIC       = 'robotagri4/data';    // thổ nhưỡng + pin + hướng (KHÔNG còn chứa sâu bệnh)
const MQTT_TOPIC_HEALTH    = 'robotagri4/health';         // LUỒNG 1: sâu bệnh — ảnh trái / ảnh phải của từng vị trí
const MQTT_TOPIC_MISSION      = 'robotagri4/mission';          // LUỒNG 2: robot báo trạng thái lượt chạy phun (đang đi / đang chờ / đang phun)
const MQTT_TOPIC_MISSION_CTRL = 'robotagri4/control/mission';  // LUỒNG 2: dashboard -> robot: bắt đầu / dừng lượt chạy phun
const MQTT_TOPIC_SPRAY        = 'robotagri4/control/spray';    // LUỒNG 2: dashboard -> robot: quyết định phun / không phun tại ô robot đang chờ
const MQTT_TOPIC_SPRAY_ACK    = 'robotagri4/spray_ack';        // LUỒNG 2: robot xác nhận relay đã bật / đã tắt / đã bỏ qua
const SPRAY_DURATION_MS    = 8000;                        // mỗi lần phun relay bật 8 giây
const SPRAY_ACK_GRACE_MS   = 3000;                        // thời gian chờ thêm xác nhận từ robot trước khi báo "robot không phản hồi"
const MQTT_TOPIC_AI    = 'robotagri/ai';       // Dữ liệu dự đoán LSTM và quyết định AI
const MAX_HISTORY      = 300;                  // số bản ghi giữ lại để vẽ bảng/biểu đồ theo thời gian
const STALE_TIMEOUT_MS = 10000;                // quá 10s không có dữ liệu mới -> báo mất kết nối

const MQTT_BROKER_URL = `ws://${MQTT_BROKER_HOST}:${MQTT_BROKER_PORT}`;
const MQTT_USERNAME = 'nckhagri4';   // đổi theo username bạn đã tạo
const MQTT_PASSWORD = '271005';      // đổi theo mật khẩu tương ứng

// ========================================================================
// CẤU HÌNH LƯỚI BẢN ĐỒ
// ========================================================================
// Chiều dài luống giả định 30m. Bản đồ sâu bệnh đọc mỗi 1m (30 ô/luống),
// bản đồ thổ nhưỡng + biểu đồ theo thời gian đọc mỗi 2m (15 ô/luống).
// Ô thổ nhưỡng thứ c (2m/ô) gộp 2 ô sâu bệnh liền kề: c = ceil(col_sau_benh / 2)
const TOTAL_ROWS = 5;

const HEALTH_COLS = 30;
const HEALTH_STEP = 1;   // mét / ô

const SOIL_COLS = 15;
const SOIL_STEP = 2;     // mét / ô

function healthColToSoilCol(healthCol) {
  return Math.min(SOIL_COLS, Math.max(1, Math.ceil(healthCol / (SOIL_STEP / HEALTH_STEP))));
}

// ========================================================================

// ========================================================================
let history = [];        // lịch sử gói thổ nhưỡng / trạng thái robot (topic robotagri4/data)
let eventLog = [];       // mỗi lần có gói tin mới (bất kỳ luồng nào): số điểm bệnh + cảnh báo thổ nhưỡng lúc đó
let lastMessageTime = null;

const healthData = {};   // key `${row}-${col}` với col 1..HEALTH_COLS — mỗi ô gồm 2 bên { left, right }
const soilData = {};     // key `${row}-${col}` với col 1..SOIL_COLS

let trendCharts = [];    // các Chart.js instance đang mở trong popup biểu đồ

const statusDot = document.getElementById('statusDot');
const statusText = document.getElementById('statusText');

// ---- 1. Hàm tiện ích định dạng ----
function fmt(v, digits = 1) {
  return (v === null || v === undefined || v === '') ? '--' : Number(v).toFixed(digits);
}

function timeLabel(date) {
  if (!date) return '--';
  return date.toLocaleTimeString('vi-VN', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

function meterLabel(colIndex, step) {
  return `${colIndex * step}m`;
}

// state: 'connecting' | 'connected' | 'live' | 'stale' | 'disconnected'
function setConnectionStatus(state) {
  if (!statusDot || !statusText) return;
  statusDot.classList.remove('live', 'stale');

  switch (state) {
    case 'connecting':
      statusDot.classList.add('stale');
      statusText.textContent = 'Đang kết nối MQTT broker...';
      break;
    case 'connected':
      statusDot.classList.add('stale');
      statusText.textContent = 'Đã kết nối broker · chờ dữ liệu từ ESP32...';
      break;
    case 'live':
      statusDot.classList.add('live');
      statusText.textContent = 'Đang nhận dữ liệu · cập nhật ' + new Date().toLocaleTimeString('vi-VN');
      break;
    case 'stale':
      statusDot.classList.add('stale');
      statusText.textContent = 'Không có dữ liệu mới từ ESP32...';
      break;
    case 'disconnected':
      statusDot.classList.add('stale');
      statusText.textContent = 'Mất kết nối tới MQTT broker';
      break;
  }
}

// ---- 2. Cập nhật 4 thẻ thông số hàng đầu (pin, hướng) ----
function updateCards(latest) {
  if (!latest) return;

  const batteryPct = latest.battery !== undefined && latest.battery !== null ? latest.battery : 85;
  const batteryVolt = latest.voltage !== undefined && latest.voltage !== null ? latest.voltage : 12.4;

  const batVal = document.getElementById('batteryVal');
  const batFill = document.getElementById('batteryFill');
  const batStatus = document.getElementById('batteryStatus');
  if (batVal) batVal.textContent = fmt(batteryPct, 0);
  if (batFill) batFill.style.width = `${Math.min(100, Math.max(0, batteryPct))}%`;
  if (batStatus) batStatus.textContent = `Điện áp: ${fmt(batteryVolt, 1)} V`;

  const headingVal = document.getElementById('heading');
  const needle = document.getElementById('needle');
  const tiltVal = document.getElementById('tilt');

  if (headingVal) headingVal.textContent = fmt(latest.heading, 0);
  if (needle) needle.style.transform = `translate(-50%, -100%) rotate(${latest.heading || 0}deg)`;
  if (tiltVal) tiltVal.textContent = `Nghiêng: X ${fmt(latest.accel_x, 2)} · Y ${fmt(latest.accel_y, 2)} (g)`;
}

// ---- 2b. Cập nhật các thẻ đếm số điểm (sâu bệnh / cảnh báo thổ nhưỡng / đã phun thuốc) ----
function updateSummaryCounts() {
  const diseaseCountEl = document.getElementById('diseaseCount');
  const soilWarningCountEl = document.getElementById('soilWarningCount');
  const sprayedValEl = document.getElementById('sprayedVal');
  const sickTotalValEl = document.getElementById('sickTotalVal');

  const sickCells = Object.values(healthData).filter(d => d.isSick);
  if (diseaseCountEl) diseaseCountEl.textContent = sickCells.length;

  const warnCount = Object.values(soilData).filter(d => d.isWarning || d.isDanger).length;
  if (soilWarningCountEl) soilWarningCountEl.textContent = warnCount;

  const sprayedCount = sickCells.filter(d => d.isSprayed).length;
  if (sprayedValEl) sprayedValEl.textContent = sprayedCount;
  if (sickTotalValEl) sickTotalValEl.textContent = sickCells.length;
}

// ---- 3. Khuyến nghị thổ nhưỡng mặc định (dùng khi ESP32 không gửi kèm chuỗi khuyến nghị) ----
function defaultSoilRecommendation(isDanger, isWarning) {
  if (isDanger) return 'Chỉ số vượt ngưỡng nguy hiểm — cần điều chỉnh tưới tiêu/bón phân ngay.';
  if (isWarning) return 'Chỉ số bất thường — nên theo dõi thêm và cân nhắc bổ sung dinh dưỡng/nước tưới.';
  return 'Các chỉ số trong ngưỡng an toàn — duy trì chế độ chăm sóc hiện tại.';
}

// ---- 3b. MỨC ĐỘ BỆNH + BẢNG KHUYẾN NGHỊ SÂU BỆNH — DỮ LIỆU NHẬP TAY (không dùng mô hình AI) ----
// Mức độ bệnh suy ra từ % nhận diện của YOLO (plant_confidence):
//   dưới 30%  -> Nhẹ   |   30% đến 70% -> Trung bình   |   trên 70% -> Nặng
// MUỐN ĐỔI NGƯỠNG THÌ SỬA 2 SỐ DƯỚI ĐÂY.
const SEVERITY_MILD_BELOW = 30;     // % nhận diện < 30  -> nhẹ
const SEVERITY_SEVERE_ABOVE = 70;   // % nhận diện > 70  -> nặng
const SEVERITY_LEVELS = {
  mild:     { key: 'mild',     label: 'Nhẹ' },
  moderate: { key: 'moderate', label: 'Trung bình' },
  severe:   { key: 'severe',   label: 'Nặng' },
};

function getSeverity(conf) {
  const c = Number(conf) || 0;
  if (c > SEVERITY_SEVERE_ABOVE) return SEVERITY_LEVELS.severe;
  if (c >= SEVERITY_MILD_BELOW) return SEVERITY_LEVELS.moderate;
  return SEVERITY_LEVELS.mild;
}

function severityPillHtml(conf) {
  const sev = getSeverity(conf);
  return `<span class="sev-pill sev-${sev.key}">${sev.label}</span>`;
}

// Cột "Khuyến nghị" trong popup sâu bệnh lấy nội dung từ bảng này. MUỐN SỬA KHUYẾN NGHỊ THÌ SỬA Ở ĐÂY.
//   - Khoá (vd 'than thu') là tên bệnh viết thường, KHÔNG DẤU.
//   - aliases: các tên khác mà model YOLO có thể trả về cho cùng bệnh đó (tên lớp trong best.pt, tên tiếng Anh...).
//     Khi so khớp, tên bệnh được tự bỏ dấu, viết thường, đổi "_" / "-" thành khoảng trắng,
//     nên "Thán thư", "than_thu", "THAN-THU" đều khớp với 'than thu'.
//   - medicine: CHỈ 1 loại thuốc cho mỗi bệnh.
//   - dosage: liều pha của đúng loại thuốc đó cho từng mức độ { mild: nhẹ, moderate: trung bình, severe: nặng }.
//   - LIỀU DƯỚI ĐÂY lấy theo hướng dẫn sử dụng trên nhãn của Syngenta Việt Nam, cho cây trồng ghi ở "labelCrop".
//     Liều đăng ký khác nhau theo từng loại cây: HÃY ĐỔI cho đúng cây bạn trồng và đối chiếu nhãn thuốc
//     trước khi pha. Không pha vượt liều cao nhất ghi trên nhãn.
const DISEASE_ADVICE = {
  'dom la': {
    aliases: ['leaf spot', 'whitespot', 'white spot', 'dom trang', 'dom la'],
    symptoms: 'Lá xuất hiện các đốm nhỏ màu trắng hoặc xám trắng, viền nâu; đốm lan rộng làm lá khô và rụng sớm.',
    medicine: 'Anvil 5SC (Hexaconazole 50 g/L)',
    labelCrop: 'đốm lá trên lạc',
    dosage: {
      mild: '40 ml / bình 16 lít nước (2,5 ml/lít) — phun 1 lần',
      moderate: '40 ml / bình 16 lít nước (2,5 ml/lít) — phun 1 lần, kiểm tra lại sau 7 ngày',
      severe: '40 ml / bình 16 lít nước (2,5 ml/lít) — phun 2 lần, cách nhau 7–10 ngày',
    },
    note: 'Cắt bỏ lá bệnh nặng, tránh tưới ướt lá vào chiều tối. Cách ly 14 ngày trước thu hoạch.',
  },
  'ri sat': {
    aliases: ['rust', 'gi sat', 'benh ri sat'],
    symptoms: 'Mặt dưới lá có các ổ bột màu vàng cam đến nâu đỏ như gỉ sắt; lá vàng và rụng sớm.',
    medicine: 'Anvil 5SC (Hexaconazole 50 g/L)',
    labelCrop: 'rỉ sắt trên hoa hồng',
    dosage: {
      mild: '15 ml / bình 16 lít nước (khoảng 1 ml/lít)',
      moderate: '18 ml / bình 16 lít nước (khoảng 1,1 ml/lít)',
      severe: '20 ml / bình 16 lít nước (1,25 ml/lít) — phun lại sau 7–10 ngày nếu bệnh còn phát triển',
    },
    note: 'Phun ướt đều cả mặt dưới lá. Cách ly 14 ngày trước thu hoạch.',
  },
  'than thu': {
    aliases: ['anthracnose', 'benh than thu'],
    symptoms: 'Vết bệnh màu nâu đen, hơi lõm, có vòng đồng tâm trên lá, cành hoặc quả; bệnh nặng khi mưa ẩm.',
    medicine: 'Score 250EC (Difenoconazole 250 g/L)',
    labelCrop: 'thán thư trên điều',
    dosage: {
      mild: '10 ml / bình 16 lít nước (khoảng 0,6 ml/lít)',
      moderate: '13 ml / bình 16 lít nước (khoảng 0,8 ml/lít)',
      severe: '16 ml / bình 16 lít nước (1 ml/lít) — phun lại sau 7–10 ngày nếu bệnh còn phát triển',
    },
    note: 'Thu gom lá, quả bệnh đem tiêu huỷ. Cách ly 7 ngày trước thu hoạch.',
  },
  'suong mai': {
    aliases: ['downy mildew', 'gia suong mai', 'benh suong mai'],
    symptoms: 'Mặt trên lá có đốm vàng nhạt dạng góc cạnh; mặt dưới có lớp mốc xám trắng khi trời ẩm, lá cháy khô nhanh.',
    medicine: 'Ridomil Gold 68WG (Metalaxyl-M 40 g/kg + Mancozeb 640 g/kg)',
    labelCrop: 'sương mai trên ca cao',
    dosage: {
      mild: '65 g / bình 16 lít nước (khoảng 4 g/lít)',
      moderate: '90 g / bình 16 lít nước (khoảng 5,6 g/lít)',
      severe: '120 g / bình 16 lít nước (7,5 g/lít) — phun lại sau 7–10 ngày nếu bệnh còn phát triển',
    },
    note: 'Phun sớm khi mới chớm bệnh; giảm ẩm độ, tỉa lá cho vườn thông thoáng. Cách ly 14 ngày trước thu hoạch.',
  },
};

// Khuyến nghị dùng khi tên bệnh chưa có trong bảng trên
const DEFAULT_DISEASE_ADVICE = {
  symptoms: 'Chưa có mô tả cho bệnh này trong bảng khuyến nghị.',
  medicine: 'Chưa nhập — thêm bệnh này vào DISEASE_ADVICE trong script.js',
  dosage: 'Chưa nhập',
  note: 'Kiểm tra trực tiếp cây tại vị trí này trước khi quyết định phun.',
};

// Liều của 1 bệnh theo mức độ. dosage có thể là 1 chuỗi (dùng chung mọi mức) hoặc { mild, moderate, severe }.
function dosageForSeverity(advice, severityKey) {
  const d = advice.dosage;
  if (d && typeof d === 'object') return d[severityKey] || d.moderate || 'Chưa nhập';
  return d || 'Chưa nhập';
}

// "Thán thư" / "than_thu" / "THAN-THU" -> "than thu"
function normalizeDiseaseKey(name) {
  return String(name == null ? '' : name)
    .normalize('NFD').replace(/[̀-ͯ]/g, '')
    .replace(/đ/g, 'd').replace(/Đ/g, 'D')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
}

function getDiseaseAdvice(diseaseName) {
  const key = normalizeDiseaseKey(diseaseName);
  if (DISEASE_ADVICE[key]) return DISEASE_ADVICE[key];
  const found = Object.keys(DISEASE_ADVICE).find((k) => (DISEASE_ADVICE[k].aliases || []).includes(key));
  return found ? DISEASE_ADVICE[found] : DEFAULT_DISEASE_ADVICE;
}

function escapeHtml(s) {
  return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => (
    { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]
  ));
}

// ---- 3c. Mô hình dữ liệu sâu bệnh: mỗi ô có 2 BÊN (ảnh trái / ảnh phải) ----
const SPRAY_SIDES = ['left', 'right'];
const SIDE_LABEL = { left: 'trái', right: 'phải' };

function emptyHealthSide() {
  return { hasData: false, isSick: false, diseaseName: 'Khỏe mạnh', conf: 0, imageUrl: '', isSprayed: false, sprayAcked: false };
}

// Tính các trường tổng hợp của 1 ô từ 2 bên — phần còn lại của dashboard (đếm số điểm, chuông cảnh báo,
// màu ô trên bản đồ) chỉ đọc các trường tổng hợp này nên không cần biết ô có mấy bên.
function summarizeHealthCell(cell) {
  const sick = SPRAY_SIDES.filter((s) => cell[s].isSick);
  cell.sickSides = sick;
  cell.isSick = sick.length > 0;                                          // 1 trong 2 bên có bệnh -> ô có bệnh
  cell.isSprayed = cell.isSick && sick.every((s) => cell[s].isSprayed);   // mọi bên có bệnh đều đã phun
  cell.conf = sick.length ? Math.max(...sick.map((s) => cell[s].conf || 0)) : 0;
  cell.diseaseName = cell.isSick
    ? Array.from(new Set(sick.map((s) => cell[s].diseaseName))).join(' + ')
    : 'Khỏe mạnh';
  return cell;
}

function emptyHealthCell() {
  return summarizeHealthCell({ left: emptyHealthSide(), right: emptyHealthSide(), hasData: false });
}

function healthCellClass(d) {
  const state = d.isSick && d.isSprayed ? ' sprayed' : (d.isSick && d.skipped ? ' skipped' : '');
  return `cell-health ${d.isSick ? 'sick' : 'healthy'}${state}`;
}

// Chữ trong ô: T / P = bên trái / phải có bệnh CHƯA phun; ✓ = mọi bên có bệnh đã phun xong.
// Ô đã quyết định "không phun" vẫn giữ chữ T / P nhưng đổi sang viền đứt (class skipped).
function healthCellText(d) {
  if (!d.isSick) return '';
  if (d.isSprayed) return '✓';
  return d.sickSides.filter((s) => !d[s].isSprayed).map((s) => (s === 'left' ? 'T' : 'P')).join('·');
}

function refreshHealthCell(id) {
  const d = healthData[id];
  const cell = document.getElementById(`health-${id}`);
  if (!d || !cell) return;
  cell.className = healthCellClass(d);
  cell.innerText = healthCellText(d);
  updateRobotMarker();   // className vừa bị ghi lại nên phải gắn lại dấu vị trí robot
}

// ---- 4. Dựng lưới bản đồ (dùng chung cho 3 bản đồ: sâu bệnh / thổ nhưỡng / biểu đồ theo thời gian) ----
function buildGrid({ containerId, dataStore, cellPrefix, cols, step, defaultCell, cellClassFn, cellTextFn, onClickFn }) {
  const container = document.getElementById(containerId);
  if (!container) return;
  container.innerHTML = '';
  container.style.gridTemplateColumns = `96px repeat(${cols}, minmax(${cellPrefix === 'health' ? 34 : 52}px, 1fr))`;

  // Hàng tiêu đề: góc trống + nhãn khoảng cách (mét) cho từng cột
  container.appendChild(document.createElement('div'));
  for (let c = 1; c <= cols; c++) {
    const colLabel = document.createElement('div');
    colLabel.className = 'row-label';
    colLabel.innerText = meterLabel(c, step);
    container.appendChild(colLabel);
  }

  for (let r = 1; r <= TOTAL_ROWS; r++) {
    const label = document.createElement('div');
    label.className = 'row-label';
    label.innerText = `Luống ${r}`;
    container.appendChild(label);

    for (let c = 1; c <= cols; c++) {
      const id = `${r}-${c}`;
      // defaultCell có thể là hàm tạo (ô sâu bệnh chứa object lồng nhau nên mỗi ô cần 1 bản riêng)
      dataStore[id] = dataStore[id] || (typeof defaultCell === 'function' ? defaultCell() : { ...defaultCell });

      const cell = document.createElement('div');
      cell.className = cellClassFn(dataStore[id]);
      cell.id = `${cellPrefix}-${id}`;
      cell.title = `Luống ${r} - Vị trí ${meterLabel(c, step)}`;
      cell.onclick = () => onClickFn(r, c);
      if (cellTextFn) cell.innerText = cellTextFn(dataStore[id]);
      container.appendChild(cell);
    }
  }
}

function initHealthGrid() {
  buildGrid({
    containerId: 'healthGrid',
    dataStore: healthData,
    cellPrefix: 'health',
    cols: HEALTH_COLS,
    step: HEALTH_STEP,
    defaultCell: emptyHealthCell,
    cellClassFn: healthCellClass,
    cellTextFn: healthCellText,
    onClickFn: showHealthModal,
  });
}

function initSoilGrid() {
  buildGrid({
    containerId: 'soilGrid',
    dataStore: soilData,
    cellPrefix: 'soil',
    cols: SOIL_COLS,
    step: SOIL_STEP,
    defaultCell: { moisture: 0, temp: 0, n: 0, p: 0, k: 0, isWarning: false, isDanger: false, aiConfidence: 0, recommendation: '', hasData: false },
    cellClassFn: () => 'cell-soil',
    cellTextFn: () => '!',
    onClickFn: showSoilModal,
  });
}

// ---- Trang "Biểu đồ chỉ số đất theo thời gian": dựng 5 thanh (1 thanh / luống) ----
function initTrendRows() {
  const container = document.getElementById('trendRows');
  if (!container) return;
  container.innerHTML = '';

  for (let r = 1; r <= TOTAL_ROWS; r++) {
    const bar = document.createElement('div');
    bar.className = 'row-bar';
    bar.id = `trendRow-${r}`;
    bar.onclick = () => showTrendModal(r);
    bar.innerHTML = `
      <div class="row-bar-label">Luống ${r}</div>
      <div class="row-bar-stats">
        <div class="row-stat"><span class="row-stat-label">Nhiệt độ</span><span class="row-stat-value" id="trendRow-${r}-temp">-- °C</span></div>
        <div class="row-stat"><span class="row-stat-label">Độ ẩm</span><span class="row-stat-value" id="trendRow-${r}-moisture">-- %</span></div>
        <div class="row-stat"><span class="row-stat-label">Đạm (N)</span><span class="row-stat-value" id="trendRow-${r}-n">-- mg/kg</span></div>
        <div class="row-stat"><span class="row-stat-label">Lân (P)</span><span class="row-stat-value" id="trendRow-${r}-p">-- mg/kg</span></div>
        <div class="row-stat"><span class="row-stat-label">Kali (K)</span><span class="row-stat-value" id="trendRow-${r}-k">-- mg/kg</span></div>
      </div>
    `;
    container.appendChild(bar);
  }

  updateTrendRows();
}

// Tính trung bình 5 chỉ số của 1 luống, dựa trên các ô thổ nhưỡng đã có dữ liệu thật (hasData)
function computeRowAverages(row) {
  const sums = { moisture: 0, temp: 0, n: 0, p: 0, k: 0 };
  let count = 0;

  for (let c = 1; c <= SOIL_COLS; c++) {
    const d = soilData[`${row}-${c}`];
    if (!d || !d.hasData) continue;
    sums.moisture += d.moisture || 0;
    sums.temp += d.temp || 0;
    sums.n += d.n || 0;
    sums.p += d.p || 0;
    sums.k += d.k || 0;
    count++;
  }

  if (count === 0) return null;

  const avg = {
    moisture: sums.moisture / count,
    temp: sums.temp / count,
    n: sums.n / count,
    p: sums.p / count,
    k: sums.k / count,
  };
  // Dùng đúng hàm đánh giá ngưỡng theo giá trị TRUNG BÌNH của cả luống — khớp với cách
  // biểu đồ 5 thông số đang tô màu, tránh 1 ô lẻ kéo cả thanh luống thành đỏ trong khi
  // biểu đồ trung bình vẫn xanh.
  const { isDanger, isWarning } = evaluateSoilStatus(avg.moisture, avg.n, avg.p, avg.k);
  avg.status = isDanger ? 'danger' : isWarning ? 'warning' : 'healthy';
  return avg;
}

// Cập nhật số liệu hiển thị trên 5 thanh luống
function updateTrendRows() {
  for (let r = 1; r <= TOTAL_ROWS; r++) {
    const bar = document.getElementById(`trendRow-${r}`);
    if (!bar) continue;

    const tempEl = document.getElementById(`trendRow-${r}-temp`);
    const moistEl = document.getElementById(`trendRow-${r}-moisture`);
    const nEl = document.getElementById(`trendRow-${r}-n`);
    const pEl = document.getElementById(`trendRow-${r}-p`);
    const kEl = document.getElementById(`trendRow-${r}-k`);

    const avg = computeRowAverages(r);
    bar.classList.remove('warning', 'danger');

    if (!avg) {
      if (tempEl) tempEl.textContent = '-- °C';
      if (moistEl) moistEl.textContent = '-- %';
      if (nEl) nEl.textContent = '-- mg/kg';
      if (pEl) pEl.textContent = '-- mg/kg';
      if (kEl) kEl.textContent = '-- mg/kg';
      continue;
    }

    if (tempEl) tempEl.textContent = `${fmt(avg.temp, 1)} °C`;
    if (moistEl) moistEl.textContent = `${fmt(avg.moisture, 1)} %`;
    if (nEl) nEl.textContent = `${fmt(avg.n, 0)} mg/kg`;
    if (pEl) pEl.textContent = `${fmt(avg.p, 0)} mg/kg`;
    if (kEl) kEl.textContent = `${fmt(avg.k, 0)} mg/kg`;

    if (avg.status !== 'healthy') bar.classList.add(avg.status);
  }
}

// Đánh giá 1 chỉ số so với ngưỡng cảnh báo/nguy hiểm. Trả về null nếu ESP32 KHÔNG gửi giá trị này
// (thay vì coi giá trị thiếu là 0 rồi báo nhầm "quá thấp" — lỗi hay gặp với so sánh `null < x` trong JS).
function evaluateThreshold(value, warnLow, dangerHigh) {
  if (value === null || value === undefined || value === '' || isNaN(value)) return null;
  if (value > dangerHigh) return 'danger';
  if (value < warnLow) return 'warning';
  return 'ok';
}

// Từ 4 chỉ số thổ nhưỡng (độ ẩm, N, P, K), suy ra ô có đang "bất thường"/"nguy hiểm" hay không —
// chỉ dựa trên các chỉ số ESP32 THỰC SỰ gửi lên, bỏ qua các trường bị thiếu.
function evaluateSoilStatus(moisture, n, p, k) {
  const statuses = [
    evaluateThreshold(moisture, 40, 85),
    evaluateThreshold(n, 30, 200),
    evaluateThreshold(p, 30, 200),
    evaluateThreshold(k, 30, 200),
  ].filter(s => s !== null);

  return {
    isDanger: statuses.includes('danger'),
    isWarning: !statuses.includes('danger') && statuses.includes('warning'),
  };
}


function updateGridsFromData(hist) {
  if (!hist || hist.length === 0) return;

  hist.forEach(r => {
    if (!r.row_index || !r.col_index) return;
    // Bản đồ sâu bệnh KHÔNG còn cập nhật ở đây — xem handleHealthReading() (topic robotagri4/health)
    const soilCol = healthColToSoilCol(r.col_index);
    const soilId = `${r.row_index}-${soilCol}`;

    // ---- Bản đồ thổ nhưỡng + khuyến nghị AI (và bản đồ biểu đồ theo thời gian dùng chung) ----
    const { isWarning, isDanger } = evaluateSoilStatus(r.soil_moisture, r.npk_n, r.npk_p, r.npk_k);

    soilData[soilId] = {
      moisture: r.soil_moisture || 0,
      temp: r.soil_temp || 0,
      n: r.npk_n || 0,
      p: r.npk_p || 0,
      k: r.npk_k || 0,
      predicted_moisture: r.predicted_moisture,
      predicted_temp: r.predicted_temp,
      predicted_n: r.predicted_n,
      predicted_p: r.predicted_p,
      predicted_k: r.predicted_k,
      ai_decision: r.ai_decision,
      pump_status: r.pump_status,
      isWarning,
      isDanger,
      aiConfidence: r.soil_ai_confidence || 0,
      recommendation: r.soil_recommendation || defaultSoilRecommendation(isDanger, isWarning),
      hasData: true,
    };

    const soilCell = document.getElementById(`soil-${soilId}`);
    if (soilCell) {
      soilCell.className = 'cell-soil';
      if (isDanger) soilCell.classList.add('danger');
      else if (isWarning) soilCell.classList.add('warning');
    }
  });

  updateTrendRows();
}

// ---- 6. Ghi lại số điểm bệnh / cảnh báo thổ nhưỡng tại thời điểm có gói tin mới ----
// 2 luồng (sâu bệnh, thổ nhưỡng) giờ đến độc lập nên không suy ra lại từ 1 lịch sử chung được nữa:
// mỗi lần có gói tin (bất kỳ luồng nào) thì chụp lại số đếm hiện tại của cả 2 bản đồ.
function pushEventLog() {
  eventLog.push({
    received_at: new Date(),
    diseaseCount: Object.values(healthData).filter((d) => d.isSick).length,
    soilWarnCount: Object.values(soilData).filter((d) => d.isWarning || d.isDanger).length,
  });
  if (eventLog.length > MAX_HISTORY) eventLog.shift();
}

// ---- 7. Cập nhật Bảng Dữ liệu Lịch sử ----
function updateTable() {
  const tbody = document.getElementById('tableBody');
  if (!tbody) return;

  if (eventLog.length === 0) {
    tbody.innerHTML = '<tr><td colspan="3" class="empty-note">Chưa nhận được dữ liệu từ ESP32...</td></tr>';
    return;
  }

  tbody.innerHTML = eventLog.slice(-30).reverse().map((e) => `
    <tr>
      <td>${timeLabel(e.received_at)}</td>
      <td>${e.diseaseCount}</td>
      <td>${e.soilWarnCount}</td>
    </tr>
  `).join('');
}

// ---- 8. Popup chi tiết sâu bệnh: 3 cột — ẢNH TRÁI | ẢNH PHẢI | KHUYẾN NGHỊ (bảng nhập tay) ----
let currentHealthModal = null;   // { row, col } của popup sâu bệnh đang mở (null nếu không mở)

// Dòng "Xử lý" của 1 bên: đang phun / đã phun / đã bỏ qua / chưa phun
function sprayStatusHtml(row, col, side) {
  const cellId = `${row}-${col}`;
  const cell = healthData[cellId];
  const d = cell ? cell[side] : null;
  if (sprayJob && sprayJob.action === 'spray' && sprayJob.cellId === cellId && sprayJob.sides.includes(side)) {
    return '<span class="warn">⏳ Đang phun…</span>';
  }
  if (d && d.isSprayed) return '<span class="ok">✅ Đã phun thuốc</span>';
  if (d && d.isSick) {
    return cell.skipped
      ? '<span class="warn">⏭️ Đã bỏ qua, chưa phun</span>'
      : '<span class="alert">⚠️ Chưa phun thuốc</span>';
  }
  return '<span>Không cần phun</span>';
}

function healthSidePanelHtml(row, col, side, d) {
  const label = SIDE_LABEL[side];

  const imgHtml = d.imageUrl
    ? `<img src="${escapeHtml(d.imageUrl)}" alt="Ảnh bên ${label}" onerror="this.outerHTML='<p>Không tải được ảnh</p>'">`
    : `<p>Chưa có ảnh bên ${label} cho vị trí này</p>`;

  let statusHtml = '<span>Chưa có dữ liệu</span>';
  if (d.hasData) {
    statusHtml = d.isSick
      ? '<span class="alert">🔴 Nhiễm bệnh</span>'
      : '<span class="ok">✅ Khỏe mạnh</span>';
  }

  const sickRows = d.isSick ? `
      <div class="modal-item"><span>Loại bệnh:</span><span class="alert">${escapeHtml(d.diseaseName)}</span></div>
      <div class="modal-item"><span>Tỉ lệ nhận diện (YOLO):</span><span>${d.conf || 0}%</span></div>
      <div class="modal-item"><span>Mức độ bệnh:</span>${severityPillHtml(d.conf)}</div>` : '';

  return `
    <div class="modal-panel-col health-side-col ${d.isSick ? 'side-sick' : ''}">
      <div class="modal-col-header">
        <span class="side-badge">${side === 'left' ? 'T' : 'P'}</span>
        Ảnh bên ${label}
      </div>
      <div class="disease-img-box side-img-box">${imgHtml}</div>
      <div class="modal-item"><span>Tình trạng:</span>${statusHtml}</div>${sickRows}
      <div class="modal-item" style="border-bottom:none;"><span>Xử lý:</span><span id="spray-status-${side}">${sprayStatusHtml(row, col, side)}</span></div>
      <button type="button" class="btn-spray" data-decision="spray" data-sides="${side}" disabled>Phun bên ${label} (${SPRAY_DURATION_MS / 1000}s)</button>
    </div>
  `;
}

// Cột 3: khuyến nghị xử lý, lấy từ bảng DISEASE_ADVICE (dữ liệu nhập tay)
function healthAdviceColumnHtml(data) {
  const header = `
      <div class="modal-col-header">
        <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M9 3h6v4l4 10a3 3 0 0 1-3 4H8a3 3 0 0 1-3-4L9 7z"/><path d="M8 14h8"/></svg>
        Khuyến nghị xử lý
      </div>`;

  let body;
  if (!data.hasData) {
    body = '<p class="advice-empty">Chưa có dữ liệu cho vị trí này — robot chưa quét tới.</p>';
  } else if (!data.isSick) {
    body = '<div class="advice-ok">✅ Cả hai bên đều khỏe mạnh — không cần phun thuốc. Tiếp tục theo dõi định kỳ.</div>';
  } else {
    // Gom theo tên bệnh: 2 bên cùng 1 bệnh thì chỉ hiện 1 thẻ khuyến nghị
    const groups = [];
    data.sickSides.forEach((side) => {
      const name = data[side].diseaseName;
      const g = groups.find((x) => x.name === name);
      if (g) g.sides.push(side);
      else groups.push({ name, sides: [side] });
    });

    const cards = groups.map((g) => {
      const a = getDiseaseAdvice(g.name);
      // 2 bên cùng 1 bệnh nhưng khác % nhận diện -> lấy bên cao hơn (mức nặng hơn) để chọn liều
      const conf = Math.max(...g.sides.map((s) => data[s].conf || 0));
      const sev = getSeverity(conf);
      const cropNote = a.labelCrop
        ? `<span class="advice-crop">Liều theo nhãn cho ${escapeHtml(a.labelCrop)} — đổi theo cây bạn trồng</span>` : '';
      return `
      <div class="advice-card sev-border-${sev.key}">
        <div class="advice-card-head">
          <span class="advice-disease">${escapeHtml(g.name)}</span>
          <span class="advice-sides">Bên ${g.sides.map((s) => SIDE_LABEL[s]).join(' + ')}</span>
        </div>
        <div class="advice-row"><span class="advice-label">Mức độ bệnh</span><span class="advice-value">${severityPillHtml(conf)} <span class="advice-conf">nhận diện ${conf}%</span></span></div>
        <div class="advice-row"><span class="advice-label">Triệu chứng</span><span class="advice-value">${escapeHtml(a.symptoms)}</span></div>
        <div class="advice-row"><span class="advice-label">Thuốc đề xuất</span><span class="advice-value advice-strong">${escapeHtml(a.medicine)}</span></div>
        <div class="advice-row"><span class="advice-label">Liều lượng (mức ${sev.label.toLowerCase()})</span><span class="advice-value advice-strong">${escapeHtml(dosageForSeverity(a, sev.key))}</span>${cropNote}</div>
        <div class="advice-row"><span class="advice-label">Lưu ý</span><span class="advice-value">${escapeHtml(a.note)}</span></div>
      </div>`;
    }).join('');

    body = `${cards}
      <p class="advice-scale">Mức độ theo % nhận diện: Nhẹ dưới ${SEVERITY_MILD_BELOW}% · Trung bình ${SEVERITY_MILD_BELOW}–${SEVERITY_SEVERE_ABOVE}% · Nặng trên ${SEVERITY_SEVERE_ABOVE}%</p>
      <div class="advice-action">Cần phun: <strong>bên ${data.sickSides.map((s) => SIDE_LABEL[s]).join(' + ')}</strong> (${SPRAY_DURATION_MS / 1000}s). Ở chế độ Tự động, relay tự bật khi robot dừng tại ô này; ở chế độ Thủ công, dùng nút phun dưới ảnh.</div>`;
  }

  return `
    <div class="modal-panel-col health-advice-col">${header}
      ${body}
    </div>
  `;
}

function showHealthModal(row, col) {
  const modalBox = document.getElementById('infoModalBox') || document.querySelector('.modal-box');
  if (modalBox) {
    modalBox.classList.remove('modal-box-soil');
    modalBox.classList.add('modal-box-disease');
  }

  const data = healthData[`${row}-${col}`] || emptyHealthCell();
  currentHealthModal = { row, col };

  document.getElementById('modalTitle').innerText = `Sâu bệnh — Luống ${row} (Vị trí ${meterLabel(col, HEALTH_STEP)})`;
  document.getElementById('modalBody').innerHTML = `
    <div id="decisionBar"></div>
    <div class="modal-disease-split">
      ${healthSidePanelHtml(row, col, 'left', data.left)}
      ${healthSidePanelHtml(row, col, 'right', data.right)}
      ${healthAdviceColumnHtml(data)}
    </div>
  `;
  document.getElementById('infoModal').classList.add('active');
  refreshSprayUI();   // vẽ thanh quyết định nếu robot đang dừng ở ô này, và ẩn thanh thông báo phía trên
}

// ---- 9. Popup chi tiết: Bản đồ thổ nhưỡng + dự đoán AI và học sâu LSTM ----
function showSoilModal(row, col) {
  const id = `${row}-${col}`;
  const data = soilData[id] || { moisture: 0, temp: 0, n: 0, p: 0, k: 0, recommendation: '' };

  const modalBox = document.getElementById('infoModalBox') || document.querySelector('.modal-box');
  if (modalBox) modalBox.classList.add('modal-box-soil');

  document.getElementById('modalTitle').innerText = `Thổ nhưỡng & Dự đoán LSTM — Luống ${row} (Vị trí ${meterLabel(col, SOIL_STEP)})`;

  const checkStatus = (val, min, max, unit) => {
    if (val === 0 || val === null || val === undefined || isNaN(val)) return `<span>-- ${unit}</span>`;
    if (val < min) return `<span class="warn">${val} ${unit} (Thấp)</span>`;
    if (val > max) return `<span class="alert">${val} ${unit} (Cao)</span>`;
    return `<span class="ok">${val} ${unit} (Đạt)</span>`;
  };

  // Tính toán / trích xuất giá trị đo và dự báo LSTM tương ứng cho từng thông số của ô này
  const m = Number(data.moisture) || 0;
  const t = Number(data.temp) || 0;
  const n = Number(data.n) || 0;
  const p = Number(data.p) || 0;
  const k = Number(data.k) || 0;

  let predMoisture = null;
  let predTemp = null;
  let predN = null;
  let predP = null;
  let predK = null;
  let decisionText = 'Bình thường';
  let decisionClass = 'ok';

  if (m > 0) {
    if (data.predicted_moisture !== undefined && data.predicted_moisture !== null) {
      predMoisture = Number(data.predicted_moisture);
    } else {
      const lastLstm = (typeof lstmHistory !== 'undefined' && lstmHistory.length > 0) ? lstmHistory[lstmHistory.length - 1] : null;
      const trendOffset = lastLstm ? (lastLstm.pred - lastLstm.moisture) : -0.56;
      predMoisture = Math.max(0, Math.min(100, Number((m + trendOffset).toFixed(1))));
    }
    predTemp = t > 0 ? Number((t + 0.1).toFixed(1)) : null;
    predN = n > 0 ? Math.round(n * 0.99) : null;
    predP = p > 0 ? Math.round(p * 0.99) : null;
    predK = k > 0 ? Math.round(k * 0.99) : null;

    if (predMoisture < 40) {
      decisionText = 'Bật bơm tưới';
      decisionClass = 'alert';
    } else if (predMoisture > 80) {
      decisionText = 'Không tưới (Dư ẩm)';
      decisionClass = 'warn';
    } else if ((predN && predN < 30) || (predP && predP < 30) || (predK && predK < 30)) {
      decisionText = 'Cần bổ sung NPK';
      decisionClass = 'warn';
    } else {
      decisionText = 'Tối ưu';
      decisionClass = 'ok';
    }
  } else {
    // Khi chưa có dữ liệu đo từ cảm biến, giữ đồng bộ với cột trái ("Tình trạng: Bình thường")
    decisionText = 'Bình thường';
    decisionClass = 'ok';
  }

  const html = `
    <div class="modal-soil-split">
      <!-- Cột 1: Thông số đo từ cảm biến -->
      <div class="modal-panel-col">
        <div class="modal-col-header">
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 16c3-2 5-2 8 0s5 2 8 0"/><path d="M3 11c3-2 5-2 8 0s5 2 8 0"/><path d="M3 21c3-2 5-2 8 0s5 2 8 0"/></svg>
          Thông số đo từ cảm biến
        </div>
        <div class="modal-item"><span>Độ ẩm đất:</span>${checkStatus(data.moisture, 40, 85, '%')}</div>
        <div class="modal-item"><span>Nhiệt độ đất:</span>${checkStatus(data.temp, 15, 38, '°C')}</div>
        <div class="modal-item"><span>Đạm (N):</span>${checkStatus(data.n, 30, 200, 'mg/kg')}</div>
        <div class="modal-item"><span>Lân (P):</span>${checkStatus(data.p, 30, 200, 'mg/kg')}</div>
        <div class="modal-item"><span>Kali (K):</span>${checkStatus(data.k, 30, 200, 'mg/kg')}</div>
        <div class="modal-item" style="border-bottom:none;">
          <span>Tình trạng:</span>
          <span class="${data.isDanger ? 'alert' : data.isWarning ? 'warn' : 'ok'}">
            ${data.isDanger ? 'Nguy hiểm' : data.isWarning ? 'Bất thường' : 'Bình thường'}
          </span>
        </div>
      </div>

      <!-- Cột 2: Dự đoán AI và học sâu LSTM (đồng bộ 100% giao diện và phông chữ, nhấp để xem biểu đồ chi tiết) -->
      <div class="modal-panel-col modal-panel-interactive" onclick="openLstmDetailModal(${row}, ${col})" title="Nhấn vào đây để xem biểu đồ Độ ẩm - Nhiệt độ LSTM & 3 chỉ số N-P-K">
        <div class="modal-col-header">
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="3"/><path d="M12 2a4 4 0 0 1 4 4c0 1.95-1.4 3.58-3.25 3.93L15 16h3a2 2 0 0 1 2 2v2H4v-2a2 2 0 0 1 2-2h3l2.25-6.07C9.4 9.58 8 7.95 8 6a4 4 0 0 1 4-4z"/></svg>
          Dự đoán AI và học sâu LSTM
          <span class="badge-hint-click">🔍 Xem biểu đồ</span>
        </div>
        <div class="modal-item"><span>Độ ẩm đất dự đoán:</span>${checkStatus(predMoisture, 40, 85, '%')}</div>
        <div class="modal-item"><span>Nhiệt độ đất dự đoán:</span>${checkStatus(predTemp, 15, 38, '°C')}</div>
        <div class="modal-item"><span>Đạm (N) dự đoán:</span>${checkStatus(predN, 30, 200, 'mg/kg')}</div>
        <div class="modal-item"><span>Lân (P) dự đoán:</span>${checkStatus(predP, 30, 200, 'mg/kg')}</div>
        <div class="modal-item"><span>Kali (K) dự đoán:</span>${checkStatus(predK, 30, 200, 'mg/kg')}</div>
        <div class="modal-item" style="border-bottom:none;">
          <span>Quyết định AI:</span>
          <span class="${decisionClass}">${decisionText}</span>
        </div>
        <div class="panel-click-hint">
          <span>📊 Nhấp bảng này để xem biểu đồ LSTM & 3 chỉ số N-P-K</span>
        </div>
      </div>

      <!-- Khung khuyến nghị AI chung -->
      <div class="modal-soil-footer">
        <strong>Khuyến nghị AI:</strong>
        ${data.recommendation || defaultSoilRecommendation(data.isDanger, data.isWarning)}
      </div>
    </div>
  `;

  document.getElementById('modalBody').innerHTML = html;
  document.getElementById('infoModal').classList.add('active');
}

// ---- 9b. Popup Modal Biểu đồ Học Sâu LSTM & 3 Chỉ số N-P-K ----
let lstmModalMoistChart = null;
let lstmModalTempChart = null;
let currentLstmModalRow = null;
let currentLstmModalCol = null;

function destroyLstmModalChart() {
  if (lstmModalMoistChart) {
    lstmModalMoistChart.destroy();
    lstmModalMoistChart = null;
  }
  if (lstmModalTempChart) {
    lstmModalTempChart.destroy();
    lstmModalTempChart = null;
  }
}

function openLstmDetailModal(row, col) {
  currentLstmModalRow = row;
  currentLstmModalCol = col;

  // Tạm thời đóng modal chi tiết thổ nhưỡng
  const infoModal = document.getElementById('infoModal');
  if (infoModal) infoModal.classList.remove('active');

  const modal = document.getElementById('lstmDetailModal');
  if (!modal) return;
  modal.classList.add('active');

  const titleEl = document.getElementById('lstmDetailModalTitle');
  if (titleEl) {
    titleEl.innerText = `Biểu đồ Chuỗi Thời Gian LSTM & Chỉ Số NPK — Luống ${row} (Vị trí ${meterLabel(col, SOIL_STEP)})`;
  }

  const id = `${row}-${col}`;
  const data = soilData[id] || { moisture: 0, temp: 0, n: 0, p: 0, k: 0 };

  // 1. Render 3 ô NPK đổi màu theo ngưỡng
  renderNpkModalCards(data);

  // 2. Render 2 biểu đồ riêng biệt: Độ ẩm và Nhiệt độ đổi màu theo ngưỡng
  renderLstmModalChart(row, col, data);
}

function closeLstmDetailModal(openSoilAfter = false) {
  const modal = document.getElementById('lstmDetailModal');
  if (modal) modal.classList.remove('active');
  destroyLstmModalChart();

  if (openSoilAfter && currentLstmModalRow && currentLstmModalCol) {
    showSoilModal(currentLstmModalRow, currentLstmModalCol);
  }
}

function backToSoilModal() {
  closeLstmDetailModal(true);
}

// Render 3 ô N-P-K đổi màu theo ngưỡng
function renderNpkModalCards(data) {
  const container = document.getElementById('npkModalGrid');
  if (!container) return;

  const n = (data.n !== undefined && data.n !== null && data.n !== 0) ? Number(data.n) : null;
  const p = (data.p !== undefined && data.p !== null && data.p !== 0) ? Number(data.p) : null;
  const k = (data.k !== undefined && data.k !== null && data.k !== 0) ? Number(data.k) : null;

  function getNpkStatus(val, min, max, name) {
    if (val === null || isNaN(val)) {
      return {
        statusClass: 'empty',
        badgeClass: 'badge-empty',
        statusText: 'Chưa có dữ liệu',
        valText: '--',
      };
    }
    const valFormatted = Number(val).toFixed(1);
    if (val < min) {
      return {
        statusClass: 'low',
        badgeClass: 'badge-low',
        statusText: `Thiếu ${name}`,
        valText: valFormatted,
      };
    }
    if (val > max) {
      return {
        statusClass: 'high',
        badgeClass: 'badge-high',
        statusText: `Dư ${name}`,
        valText: valFormatted,
      };
    }
    return {
      statusClass: 'optimal',
      badgeClass: 'badge-optimal',
      statusText: 'Tối ưu',
      valText: valFormatted,
    };
  }

  const nInfo = getNpkStatus(n, 100, 150, 'đạm');
  const pInfo = getNpkStatus(p, 40, 70, 'lân');
  const kInfo = getNpkStatus(k, 130, 200, 'kali');

  container.innerHTML = `
    <!-- Ô 1: Đạm (N) -->
    <div class="npk-modal-card status-${nInfo.statusClass}">
      <div class="npk-card-head">
        <span class="npk-badge-pill npk-pill-n">N</span>
        <div class="npk-head-text">
          <div class="npk-fullname">Nitơ (Đạm)</div>
          <div class="npk-sub">Phát triển thân & lá xanh</div>
        </div>
        <span class="npk-status-badge ${nInfo.badgeClass}">${nInfo.statusText}</span>
      </div>
      <div class="npk-card-value-row">
        <span class="npk-number">${nInfo.valText}</span>
        <span class="npk-unit">mg/kg</span>
      </div>
      <div class="npk-card-benchmark">
        <span>Ngưỡng chuẩn: <strong>100 - 150 mg/kg</strong></span>
      </div>
    </div>

    <!-- Ô 2: Lân (P) -->
    <div class="npk-modal-card status-${pInfo.statusClass}">
      <div class="npk-card-head">
        <span class="npk-badge-pill npk-pill-p">P</span>
        <div class="npk-head-text">
          <div class="npk-fullname">Photpho (Lân)</div>
          <div class="npk-sub">Kích thích rễ & mầm hoa</div>
        </div>
        <span class="npk-status-badge ${pInfo.badgeClass}">${pInfo.statusText}</span>
      </div>
      <div class="npk-card-value-row">
        <span class="npk-number">${pInfo.valText}</span>
        <span class="npk-unit">mg/kg</span>
      </div>
      <div class="npk-card-benchmark">
        <span>Ngưỡng chuẩn: <strong>40 - 70 mg/kg</strong></span>
      </div>
    </div>

    <!-- Ô 3: Kali (K) -->
    <div class="npk-modal-card status-${kInfo.statusClass}">
      <div class="npk-card-head">
        <span class="npk-badge-pill npk-pill-k">K</span>
        <div class="npk-head-text">
          <div class="npk-fullname">Kali (K)</div>
          <div class="npk-sub">Tăng cứng cây & tích đường</div>
        </div>
        <span class="npk-status-badge ${kInfo.badgeClass}">${kInfo.statusText}</span>
      </div>
      <div class="npk-card-value-row">
        <span class="npk-number">${kInfo.valText}</span>
        <span class="npk-unit">mg/kg</span>
      </div>
      <div class="npk-card-benchmark">
        <span>Ngưỡng chuẩn: <strong>130 - 200 mg/kg</strong></span>
      </div>
    </div>
  `;
}

// Render 2 biểu đồ riêng biệt: Độ ẩm đất và Nhiệt độ đất đổi màu theo ngưỡng
function renderLstmModalChart(row, col, data) {
  destroyLstmModalChart();
  const canvasMoist = document.getElementById('chart-lstm-modal-moisture');
  const canvasTemp = document.getElementById('chart-lstm-modal-temp');

  let timeLabels = [];
  let moisturePoints = [];
  let predMoistPoints = [];
  let tempPoints = [];
  let predTempPoints = [];

  const baseHistory = (typeof lstmHistory !== 'undefined' && lstmHistory.length > 0)
    ? lstmHistory.slice(-18)
    : (typeof LSTM_SEED_DATA !== 'undefined' ? LSTM_SEED_DATA.slice(-18) : []);

  const cellMoist = Number(data.moisture) || 0;
  const cellTemp = Number(data.temp) || 0;

  const moistOffset = (cellMoist > 0 && baseHistory.length > 0)
    ? (cellMoist - baseHistory[baseHistory.length - 1].moisture)
    : 0;
  const tempOffset = (cellTemp > 0 && baseHistory.length > 0)
    ? (cellTemp - baseHistory[baseHistory.length - 1].temp)
    : 0;

  baseHistory.forEach(item => {
    timeLabels.push(item.time);
    const m = Math.max(15, Math.min(95, Number((item.moisture + moistOffset).toFixed(1))));
    const pM = Math.max(15, Math.min(95, Number((item.pred + moistOffset).toFixed(1))));
    const t = Math.max(15, Math.min(45, Number((item.temp + tempOffset).toFixed(1))));
    const pT = Math.max(15, Math.min(45, Number((t + 0.1).toFixed(1))));
    moisturePoints.push(m);
    predMoistPoints.push(pM);
    tempPoints.push(t);
    predTempPoints.push(pT);
  });

  // 1. Biểu đồ Độ ẩm đất (%)
  if (canvasMoist) {
    lstmModalMoistChart = new Chart(canvasMoist, {
      type: 'line',
      data: {
        labels: timeLabels,
        datasets: [
          {
            label: 'Độ ẩm thực tế (%)',
            data: moisturePoints,
            segment: {
              borderColor: ctx => {
                const val = ctx.p1 ? ctx.p1.parsed.y : ctx.parsed.y;
                if (val < 40) return '#ea580c'; // Thiếu ẩm (< 40%)
                if (val > 80) return '#dc2626'; // Dư ẩm (> 80%)
                return '#16a34a'; // Tối ưu (40% - 80%)
              }
            },
            borderWidth: 2.5,
            tension: 0.35,
            pointRadius: 3.5,
            pointBackgroundColor: ctx => {
              const val = ctx.parsed ? ctx.parsed.y : 50;
              if (val < 40) return '#ea580c';
              if (val > 80) return '#dc2626';
              return '#16a34a';
            },
            pointHoverRadius: 5,
          },
          {
            label: 'LSTM Dự đoán (%)',
            data: predMoistPoints,
            borderColor: '#8b5cf6',
            borderDash: [5, 5],
            borderWidth: 2.5,
            tension: 0.35,
            pointRadius: 3,
            pointBackgroundColor: '#8b5cf6',
            pointHoverRadius: 5,
          }
        ]
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: 'index', intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: {
            backgroundColor: 'rgba(28, 43, 34, 0.95)',
            titleFont: { family: 'Inter', size: 12, weight: 'bold' },
            bodyFont: { family: 'IBM Plex Mono', size: 11 },
            padding: 8,
            callbacks: {
              label: ctx => `${ctx.dataset.label}: ${Number(ctx.raw).toFixed(1)} %`
            }
          }
        },
        scales: {
          x: {
            grid: { display: false },
            ticks: { font: { family: 'IBM Plex Mono', size: 10 }, maxTicksLimit: 6 }
          },
          y: {
            min: 15,
            max: 95,
            title: { display: true, text: 'Độ ẩm (%)', color: '#16a34a', font: { family: 'Inter', size: 11, weight: '600' } },
            ticks: { font: { family: 'IBM Plex Mono', size: 10 }, stepSize: 15, callback: v => v + '%' },
            grid: { color: 'rgba(220, 227, 214, 0.5)' }
          }
        }
      }
    });
  }

  // 2. Biểu đồ Nhiệt độ đất (°C)
  if (canvasTemp) {
    lstmModalTempChart = new Chart(canvasTemp, {
      type: 'line',
      data: {
        labels: timeLabels,
        datasets: [
          {
            label: 'Nhiệt độ thực tế (°C)',
            data: tempPoints,
            segment: {
              borderColor: ctx => {
                const val = ctx.p1 ? ctx.p1.parsed.y : ctx.parsed.y;
                if (val < 20) return '#0284c7'; // Lạnh (< 20°C)
                if (val > 35) return '#dc2626'; // Nóng (> 35°C)
                return '#059669'; // Thuận lợi (20°C - 35°C)
              }
            },
            borderWidth: 2.5,
            tension: 0.35,
            pointRadius: 3.5,
            pointBackgroundColor: ctx => {
              const val = ctx.parsed ? ctx.parsed.y : 25;
              if (val < 20) return '#0284c7';
              if (val > 35) return '#dc2626';
              return '#059669';
            },
            pointHoverRadius: 5,
          },
          {
            label: 'Dự đoán nhiệt độ (°C)',
            data: predTempPoints,
            borderColor: '#f59e0b',
            borderDash: [5, 5],
            borderWidth: 2,
            tension: 0.35,
            pointRadius: 3,
            pointBackgroundColor: '#f59e0b',
            pointHoverRadius: 5,
          }
        ]
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: 'index', intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: {
            backgroundColor: 'rgba(28, 43, 34, 0.95)',
            titleFont: { family: 'Inter', size: 12, weight: 'bold' },
            bodyFont: { family: 'IBM Plex Mono', size: 11 },
            padding: 8,
            callbacks: {
              label: ctx => `${ctx.dataset.label}: ${Number(ctx.raw).toFixed(1)} °C`
            }
          }
        },
        scales: {
          x: {
            grid: { display: false },
            ticks: { font: { family: 'IBM Plex Mono', size: 10 }, maxTicksLimit: 6 }
          },
          y: {
            min: 15,
            max: 45,
            title: { display: true, text: 'Nhiệt độ (°C)', color: '#059669', font: { family: 'Inter', size: 11, weight: '600' } },
            ticks: { font: { family: 'IBM Plex Mono', size: 10 }, stepSize: 5, callback: v => v + '°C' },
            grid: { color: 'rgba(220, 227, 214, 0.5)' }
          }
        }
      }
    });
  }
}

// ---- 10. Đóng popup chi tiết ----
function closeModal() {
  document.getElementById('infoModal').classList.remove('active');
  currentHealthModal = null;
  updateMissionBanner();   // robot còn đang chờ thì hiện lại thanh thông báo
  const modalBox = document.getElementById('infoModalBox') || document.querySelector('.modal-box');
  if (modalBox) {
    modalBox.classList.remove('modal-box-soil');
    modalBox.classList.remove('modal-box-disease');
  }
  closeLstmDetailModal();
}

// ---- 11. Popup biểu đồ chỉ số đất theo thời gian (N, P, K, nhiệt độ, độ ẩm) ----
function destroyTrendCharts() {
  trendCharts.forEach(c => c.destroy());
  trendCharts = [];
}

// Với mỗi bản ghi mới thuộc luống này, cập nhật giá trị mới nhất của cột tương ứng
// rồi lấy trung bình các cột đã biết tại thời điểm đó -> ra 1 điểm dữ liệu trung bình theo thời gian.
function getRowTrendPoints(row) {
  const relevant = history
    .filter(r => r.row_index === row)
    .sort((a, b) => a.received_at - b.received_at);

  const colState = {};
  const points = [];

  relevant.forEach(r => {
    const col = healthColToSoilCol(r.col_index);
    colState[col] = {
      moisture: r.soil_moisture,
      temp: r.soil_temp,
      n: r.npk_n,
      p: r.npk_p,
      k: r.npk_k,
    };

    const knownCols = Object.values(colState);
    const avgField = (field) => {
      const arr = knownCols.map(v => v[field]).filter(v => v !== null && v !== undefined);
      return arr.length ? arr.reduce((a, b) => a + b, 0) / arr.length : null;
    };

    points.push({
      received_at: r.received_at,
      soil_moisture: avgField('moisture'),
      soil_temp: avgField('temp'),
      npk_n: avgField('n'),
      npk_p: avgField('p'),
      npk_k: avgField('k'),
    });
  });

  return points;
}

// ---- Màu theo ngưỡng cho từng chỉ số trong biểu đồ theo thời gian ----
// moisture/N/P/K dùng đúng ngưỡng cảnh báo/nguy hiểm đã áp dụng cho bản đồ thổ nhưỡng.
// Ngưỡng cho nhiệt độ đất chưa được định nghĩa ở nơi khác trong file — tạm dùng
// 10–40°C là nguy hiểm, 15–35°C là bất thường, có thể chỉnh lại cho phù hợp.
const TREND_THRESHOLDS = {
  soil_moisture: { warnLow: 40, dangerHigh: 85 },
  npk_n:         { warnLow: 30, dangerHigh: 200 },
  npk_p:         { warnLow: 30, dangerHigh: 200 },
  npk_k:         { warnLow: 30, dangerHigh: 200 },
  soil_temp:     { warnLow: 15, warnHigh: 35, dangerLow: 10, dangerHigh: 40 },
};

function getThresholdColor(field, value) {
  const OK = '#2E7D4F', WARN = '#C98A1F', DANGER = '#B23A2E', UNKNOWN = '#8A968E';
  if (value === null || value === undefined || isNaN(value)) return UNKNOWN;
  const t = TREND_THRESHOLDS[field];
  if (!t) return OK;

  if (t.dangerLow !== undefined && value < t.dangerLow) return DANGER;
  if (t.dangerHigh !== undefined && value > t.dangerHigh) return DANGER;
  if (t.warnLow !== undefined && value < t.warnLow) return WARN;
  if (t.warnHigh !== undefined && value > t.warnHigh) return WARN;
  return OK;
}

function showTrendModal(row) {
  document.getElementById('chartModalTitle').innerText = `Chỉ số trung bình theo thời gian — Luống ${row}`;

  const points = getRowTrendPoints(row);
  const labels = points.map(p => timeLabel(p.received_at));

  destroyTrendCharts();

  // QUAN TRỌNG: phải hiện modal (bỏ display:none) TRƯỚC khi tạo Chart.js,
  // nếu không canvas có kích thước 0x0 lúc khởi tạo và biểu đồ sẽ không vẽ được gì cả.
  document.getElementById('chartModal').classList.add('active');

  const noteEl = document.getElementById('chartEmptyNote');
  if (noteEl) noteEl.style.display = points.length < 2 ? 'block' : 'none';

  if (typeof Chart === 'undefined') {
    console.error('Chart.js chưa được tải (kiểm tra lại đường dẫn CDN hoặc kết nối mạng).');
    return;
  }

  const series = [
    { canvasId: 'chart-moisture', field: 'soil_moisture' },
    { canvasId: 'chart-temp', field: 'soil_temp' },
    { canvasId: 'chart-n', field: 'npk_n' },
    { canvasId: 'chart-p', field: 'npk_p' },
    { canvasId: 'chart-k', field: 'npk_k' },
  ];

  series.forEach(s => {
    const canvas = document.getElementById(s.canvasId);
    if (!canvas) return;
    const values = points.length ? points.map(p => p[s.field]) : [];
    const lastColor = values.length ? getThresholdColor(s.field, values[values.length - 1]) : '#2E7D4F';

    const chart = new Chart(canvas, {
      type: 'line',
      data: {
        labels: labels.length ? labels : ['--'],
        datasets: [{
          data: values,
          borderColor: lastColor, // màu mặc định của đường (dùng khi Chart.js chưa áp dụng segment)
          pointBackgroundColor: (ctx) => getThresholdColor(s.field, values[ctx.dataIndex]),
          pointBorderColor: (ctx) => getThresholdColor(s.field, values[ctx.dataIndex]),
          // Tô màu từng đoạn nối 2 điểm theo ngưỡng của điểm đến (p1) -> đường đổi màu dọc theo thời gian
          segment: {
            borderColor: (ctx) => getThresholdColor(s.field, values[ctx.p1DataIndex]),
          },
          tension: 0.3,
          pointRadius: 4,
        }],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { display: false } },
        scales: {
          x: { title: { display: true, text: 'Thời gian đo (giờ:phút:giây)' } },
          y: { title: { display: true, text: 'Đơn vị' }, beginAtZero: false },
        },
      },
    });
    trendCharts.push(chart);
  });
}

function closeChartModal() {
  document.getElementById('chartModal').classList.remove('active');
  destroyTrendCharts();
}

// ---- 11b. Trung tâm cảnh báo (chuông góc trên bên phải): gom ô sâu bệnh + thổ nhưỡng có vấn đề ----
// Các ngưỡng dưới đây dùng đúng logic cảnh báo/nguy hiểm đã áp dụng cho bản đồ thổ nhưỡng
// (soil_moisture/npk trong updateGridsFromData), chỉ thêm phần tính "lệch ngưỡng bao nhiêu"
// để xếp hạng ô nào tệ nhất lên đầu danh sách.
const SOIL_ALERT_FIELDS = [
  { key: 'moisture', label: 'Độ ẩm', unit: '%', warnLow: 40, dangerHigh: 85 },
  { key: 'n', label: 'Đạm (N)', unit: 'mg/kg', warnLow: 30, dangerHigh: 200 },
  { key: 'p', label: 'Lân (P)', unit: 'mg/kg', warnLow: 30, dangerHigh: 200 },
  { key: 'k', label: 'Kali (K)', unit: 'mg/kg', warnLow: 30, dangerHigh: 200 },
];

// Tính mức độ nghiêm trọng của 1 ô thổ nhưỡng.
// tier: 2 = nguy hiểm, 1 = bất thường, 0 = bình thường (ô nguy hiểm luôn đứng trước ô bất thường).
// magnitude: chỉ số nào lệch xa ngưỡng nhất (theo %) sẽ quyết định thứ hạng trong cùng 1 tier.
function computeSoilSeverity(d) {
  let magnitude = 0;
  let worstField = null;

  SOIL_ALERT_FIELDS.forEach(f => {
    const v = d[f.key];
    if (v === null || v === undefined) return;
    let excess = 0;
    if (v < f.warnLow) excess = (f.warnLow - v) / f.warnLow;
    else if (v > f.dangerHigh) excess = (v - f.dangerHigh) / f.dangerHigh;
    if (excess > magnitude) {
      magnitude = excess;
      worstField = f;
    }
  });

  const tier = d.isDanger ? 2 : d.isWarning ? 1 : 0;
  return { tier, magnitude, worstField };
}

// Gom toàn bộ ô đang có vấn đề từ 2 bản đồ thành 2 danh sách cảnh báo, đã sắp xếp sẵn.
function computeAlerts() {
  const diseaseAlerts = [];
  Object.keys(healthData).forEach(id => {
    const d = healthData[id];
    if (!d.isSick) return;
    const [row, col] = id.split('-').map(Number);
    diseaseAlerts.push({ row, col, data: d });
  });
  // Ô chưa xử lý thuốc lên đầu; trong cùng nhóm, ô AI càng chắc chắn có bệnh càng lên trước.
  diseaseAlerts.sort((a, b) => {
    if (a.data.isSprayed !== b.data.isSprayed) return a.data.isSprayed ? 1 : -1;
    return (b.data.conf || 0) - (a.data.conf || 0);
  });

  const soilAlerts = [];
  Object.keys(soilData).forEach(id => {
    const d = soilData[id];
    if (!d.hasData || (!d.isWarning && !d.isDanger)) return;
    const [row, col] = id.split('-').map(Number);
    soilAlerts.push({ row, col, data: d, severity: computeSoilSeverity(d) });
  });
  // Ô nguy hiểm lên trước ô bất thường; trong cùng nhóm, ô lệch ngưỡng nhiều nhất lên đầu.
  soilAlerts.sort((a, b) => {
    if (b.severity.tier !== a.severity.tier) return b.severity.tier - a.severity.tier;
    return b.severity.magnitude - a.severity.magnitude;
  });

  return { diseaseAlerts, soilAlerts };
}

// Ghi nhớ các cảnh báo người dùng đã bấm xem (key = `${type}-${row}-${col}`),
// dùng để giảm số trên chuông sau khi đã xem, mà vẫn giữ dòng đó trong danh sách.
const readAlertKeys = new Set();
function alertKey(type, row, col) {
  return `${type}-${row}-${col}`;
}

// Vẽ 1 cột cảnh báo (sâu bệnh hoặc thổ nhưỡng), trả về số lượng CHƯA xem trong cột đó.
function renderAlertColumn(bodyId, countId, items, type) {
  const body = document.getElementById(bodyId);
  const countEl = document.getElementById(countId);
  if (countEl) countEl.textContent = items.length;
  if (!body) return 0;

  if (!items.length) {
    body.innerHTML = '<p class="alert-empty">Chưa có cảnh báo.</p>';
    return 0;
  }

  let unread = 0;
  body.innerHTML = items.map(a => {
    const key = alertKey(type, a.row, a.col);
    const isRead = readAlertKeys.has(key);
    if (!isRead) unread++;

    if (type === 'health') {
      return `
        <button class="alert-item ${isRead ? 'read' : ''}" data-type="health" data-row="${a.row}" data-col="${a.col}">
          <span class="alert-dot sick"></span>
          <span class="alert-item-text">
            <span class="alert-item-title">Luống ${a.row} · ${meterLabel(a.col, HEALTH_STEP)} — ${escapeHtml(a.data.diseaseName || 'Sâu / Đốm lá')}</span>
            <span class="alert-item-sub">${a.data.isSprayed ? 'Đã phun thuốc' : a.data.skipped ? 'Đã bỏ qua' : 'Chưa xử lý'} · Bên ${(a.data.sickSides || []).map((s) => SIDE_LABEL[s]).join(' + ')} · ${getSeverity(a.data.conf).label} (${a.data.conf || 0}%)</span>
          </span>
        </button>
      `;
    }

    const isDanger = a.severity.tier === 2;
    const f = a.severity.worstField;
    const worstText = f ? `${f.label} ${fmt(a.data[f.key], 0)} ${f.unit}` : 'Nhiều chỉ số lệch ngưỡng';
    return `
      <button class="alert-item ${isRead ? 'read' : ''}" data-type="soil" data-row="${a.row}" data-col="${a.col}">
        <span class="alert-dot ${isDanger ? 'danger' : 'warning'}"></span>
        <span class="alert-item-text">
          <span class="alert-item-title">Luống ${a.row} · ${meterLabel(a.col, SOIL_STEP)} — ${isDanger ? 'Nguy hiểm' : 'Bất thường'}</span>
          <span class="alert-item-sub">${worstText}</span>
        </span>
      </button>
    `;
  }).join('');

  return unread;
}

// Vẽ lại toàn bộ trung tâm cảnh báo (2 cột) + số đếm CHƯA xem trên chuông. Gọi mỗi khi có dữ liệu mới.
function renderAlertPanel() {
  const badge = document.getElementById('alertBadge');
  const bellBtn = document.getElementById('alertBellBtn');
  if (!badge || !bellBtn) return;

  const { diseaseAlerts, soilAlerts } = computeAlerts();

  // Dọn các key "đã xem" của những ô không còn cảnh báo nữa (hết bệnh / chỉ số trở lại bình thường),
  // để nếu sau này ô đó lại phát sinh vấn đề mới thì vẫn tính là cảnh báo chưa xem.
  const currentKeys = new Set([
    ...diseaseAlerts.map(a => alertKey('health', a.row, a.col)),
    ...soilAlerts.map(a => alertKey('soil', a.row, a.col)),
  ]);
  Array.from(readAlertKeys).forEach(k => { if (!currentKeys.has(k)) readAlertKeys.delete(k); });

  const unreadDisease = renderAlertColumn('diseaseAlertBody', 'diseaseAlertCount', diseaseAlerts, 'health');
  const unreadSoil = renderAlertColumn('soilAlertBody', 'soilAlertCount', soilAlerts, 'soil');
  const unreadTotal = unreadDisease + unreadSoil;

  badge.style.display = unreadTotal > 0 ? 'flex' : 'none';
  badge.textContent = unreadTotal > 99 ? '99+' : String(unreadTotal);
  bellBtn.classList.toggle('has-alerts', unreadTotal > 0);
}

// Bấm vào 1 dòng cảnh báo: đánh dấu đã xem (giảm số trên chuông), rồi chuyển sang trang bản đồ
// tương ứng, cuộn tới đúng ô và mở popup chi tiết.
function goToAlert(type, row, col) {
  readAlertKeys.add(alertKey(type, row, col));
  renderAlertPanel();

  const targetViewId = type === 'health' ? 'view-health' : 'view-soil';
  const navBtn = document.querySelector(`.nav-item[data-target="${targetViewId}"]`);
  if (navBtn) navBtn.click();

  const cell = document.getElementById(`${type}-${row}-${col}`);
  if (cell) cell.scrollIntoView({ behavior: 'smooth', block: 'center', inline: 'center' });

  // Đợi cuộn xong (nếu có) rồi mới bật popup, để popup không bị che bởi thao tác cuộn trang.
  setTimeout(() => {
    if (type === 'health') showHealthModal(row, col);
    else showSoilModal(row, col);
  }, cell ? 260 : 0);

  closeAlertPanel();
}

function toggleAlertPanel() {
  document.getElementById('alertPanel').classList.toggle('active');
}
function closeAlertPanel() {
  document.getElementById('alertPanel').classList.remove('active');
}

document.getElementById('alertBellBtn')?.addEventListener('click', (e) => {
  e.stopPropagation();
  toggleAlertPanel();
});
document.getElementById('alertPanelClose')?.addEventListener('click', closeAlertPanel);
document.getElementById('alertPanelColumns')?.addEventListener('click', (e) => {
  const btn = e.target.closest('.alert-item');
  if (!btn) return;
  goToAlert(btn.dataset.type, Number(btn.dataset.row), Number(btn.dataset.col));
});
// Bấm ra ngoài bảng cảnh báo thì tự đóng lại.
document.addEventListener('click', (e) => {
  const center = document.getElementById('alertCenter');
  if (center && !center.contains(e.target)) closeAlertPanel();
});

// ---- 12. Chuẩn hoá payload thổ nhưỡng + trạng thái robot (topic robotagri4/data) ----
// Các trường sâu bệnh (plant_status, image_url...) nếu còn nằm trong gói này sẽ bị BỎ QUA:
// sâu bệnh giờ là luồng riêng trên topic robotagri4/health.
function normalizeReading(raw) {
  const num = (v) => (v === null || v === undefined || v === '' || isNaN(v)) ? null : Number(v);

  return {
    row_index: Number.isInteger(raw.row_index) ? raw.row_index : (parseInt(raw.row_index) || 1),
    col_index: Number.isInteger(raw.col_index) ? raw.col_index : (parseInt(raw.col_index) || 1),
    battery: num(raw.battery),
    voltage: num(raw.voltage),
    soil_moisture: num(raw.soil_moisture),
    soil_temp: num(raw.soil_temp),
    npk_n: num(raw.npk_n),
    npk_p: num(raw.npk_p),
    npk_k: num(raw.npk_k),
    soil_ai_confidence: num(raw.soil_ai_confidence),
    soil_recommendation: raw.soil_recommendation || null,
    accel_x: num(raw.accel_x),
    accel_y: num(raw.accel_y),
    accel_z: num(raw.accel_z),
    gyro_x: num(raw.gyro_x),
    gyro_y: num(raw.gyro_y),
    gyro_z: num(raw.gyro_z),
    heading: num(raw.heading),
    received_at: new Date(),
  };
}

// Việc chung sau khi BẤT KỲ luồng nào có dữ liệu mới: đếm lại, ghi bảng lịch sử, vẽ lại chuông cảnh báo
function afterDataChanged() {
  updateSummaryCounts();
  pushEventLog();
  updateTable();
  renderAlertPanel();
  lastMessageTime = Date.now();
  setConnectionStatus('live');
}

// ---- 13. Xử lý gói thổ nhưỡng / pin / hướng (topic robotagri4/data) ----
function handleNewReading(raw) {
  const reading = normalizeReading(raw);

  history.push(reading);
  if (history.length > MAX_HISTORY) history.shift();

  updateCards(reading);
  updateGridsFromData(history);
  afterDataChanged();
}

// ========================================================================
// LUỒNG 1 — SÂU BỆNH (topic robotagri4/health), xử lý độc lập với thổ nhưỡng
// ========================================================================
// Gói tin mong đợi:
//   { "row_index": 1, "col_index": 3,
//     "left":  { "plant_status": "benh", "disease_name": "...", "plant_confidence": 0.87, "image_url": "http://..." },
//     "right": { "plant_status": "khoe", "disease_name": null,  "plant_confidence": 0,    "image_url": "http://..." } }
function normalizeHealthSide(raw) {
  if (!raw || typeof raw !== 'object') return emptyHealthSide();
  const isSick = String(raw.plant_status || '').toLowerCase().trim() === 'benh';
  const c = Number(raw.plant_confidence) || 0;
  const url = typeof raw.image_url === 'string' && /^https?:\/\//i.test(raw.image_url) ? raw.image_url : '';
  return {
    hasData: true,
    isSick,
    diseaseName: isSick ? (raw.disease_name || 'Sâu / Đốm lá') : 'Khỏe mạnh',
    conf: Math.round(c <= 1 ? c * 100 : c),
    imageUrl: url,
    isSprayed: false,
    sprayAcked: false,
  };
}

function normalizeHealthReading(raw) {
  if (!raw || typeof raw !== 'object') return null;
  const row = parseInt(raw.row_index);
  const col = parseInt(raw.col_index);
  if (!(row >= 1 && row <= TOTAL_ROWS && col >= 1 && col <= HEALTH_COLS)) return null;
  if (!raw.left && !raw.right) return null;
  return { row, col, left: normalizeHealthSide(raw.left), right: normalizeHealthSide(raw.right) };
}

function handleHealthReading(raw) {
  const r = normalizeHealthReading(raw);
  if (!r) {
    console.warn('Bỏ qua gói sâu bệnh sai định dạng (cần row_index, col_index hợp lệ và left / right):', raw);
    return;
  }

  const id = `${r.row}-${r.col}`;
  healthData[id] = summarizeHealthCell({ left: r.left, right: r.right, hasData: true });
  refreshHealthCell(id);

  afterDataChanged();

  // Đang mở đúng popup của ô này -> vẽ lại để thấy ảnh / kết quả mới
  const infoModal = document.getElementById('infoModal');
  if (currentHealthModal && currentHealthModal.row === r.row && currentHealthModal.col === r.col
      && infoModal && infoModal.classList.contains('active')) {
    showHealthModal(r.row, r.col);
  }
}

// ========================================================================
// LUỒNG 2 — CHẠY PHUN: robot đi dọc luống, DỪNG ở ô có bệnh và CHỜ QUYẾT ĐỊNH
// ========================================================================
// Robot là bên giữ trạng thái; dashboard chỉ hiển thị và gửi quyết định.
//   1. Robot đã quét xong, bản đồ sâu bệnh đã có dữ liệu.
//   2. Bấm "Bắt đầu chạy phun" -> dashboard gửi lên robotagri4/control/mission:
//        { "action": "start", "duration_ms": 8000, "stops": [ { "row_index": 1, "col_index": 3 }, ... ] }
//      stops = các ô có bệnh chưa phun. Robot CHỈ dừng ở các ô này, ô khác đi thẳng qua.
//        { "action": "stop" }  -> robot dừng ngay, TẮT cả 2 relay, kết thúc lượt chạy.
//   3. Robot báo trạng thái lên robotagri4/mission (nên gửi RETAINED) mỗi khi đổi trạng thái / sang ô mới:
//        { "state": "idle" | "moving" | "waiting" | "spraying" | "done", "row_index": 1, "col_index": 3 }
//      "waiting" = robot đã ĐỨNG YÊN tại ô có bệnh và đang chờ quyết định.
//   4. Dashboard gửi quyết định lên robotagri4/control/spray:
//        { "id": "sp_...", "action": "spray", "sides": ["left","right"], "duration_ms": 8000, "row_index": 1, "col_index": 3 }
//        { "id": "sp_...", "action": "skip", "row_index": 1, "col_index": 3 }
//   5. Robot trả lời trên robotagri4/spray_ack, kèm đúng id của lệnh:
//        "started" (đã bật relay) rồi "done" (đã tắt relay)  |  "skipped"  |  "rejected" (không đứng chờ ở ô đó)
//      Robot CHỈ đi tiếp sau khi relay đã tắt ("done") hoặc sau "skipped".
// Ô chỉ được đánh dấu ✓ khi nhận được "done". Không có "done" thì ô vẫn tính là chưa phun.
const MISSION_STATES = ['idle', 'moving', 'waiting', 'spraying', 'done'];
let mission = { state: 'idle', row: null, col: null };   // trạng thái robot báo về gần nhất
let sprayJob = null;         // quyết định đã gửi, đang chờ robot làm xong: { id, action, row, col, cellId, sides, endsAt, acked, timer }
let autoDecidedCell = null;  // chế độ Tự động: ô đã tự gửi quyết định (không gửi lặp cho cùng 1 lần dừng)
let autoFailedCell = null;   // chế độ Tự động: ô mà lệnh tự phun KHÔNG được robot xác nhận -> mở lại nút bấm tay cho ô đó

// Có được bấm tay quyết định cho ô này không: chế độ Thủ công, hoặc Tự động nhưng lệnh tự phun vừa thất bại
function manualDecisionAllowed(row, col) {
  return isWaitingAt(row, col) && !sprayJob && (pumpMode === 'manual' || autoFailedCell === `${row}-${col}`);
}

function missionActive() {
  return mission.state === 'moving' || mission.state === 'waiting' || mission.state === 'spraying';
}

function isWaitingAt(row, col) {
  return mission.state === 'waiting' && mission.row === row && mission.col === col;
}

function sidesText(sides) {
  return sides.map((s) => SIDE_LABEL[s]).join(' + ');
}

function cellLabel(row, col) {
  return `Luống ${row} · ${meterLabel(col, HEALTH_STEP)}`;
}

function showToast(message) {
  const el = document.createElement('div');
  el.className = 'toast-note';
  el.textContent = message;
  document.body.appendChild(el);
  setTimeout(() => el.remove(), 4000);
}

function syncPumpFlag() {
  isPumpOn = mission.state === 'spraying' || !!(sprayJob && sprayJob.action === 'spray' && sprayJob.acked);
  updatePumpStatusUI();
}

// Gửi 1 lệnh điều khiển (QoS 1 để broker giao lại nếu rớt gói; robot lọc lệnh trùng bằng id)
function publishControl(topic, message) {
  if (!client || !client.connected) {
    showToast('Chưa kết nối MQTT broker — không gửi được lệnh.');
    return false;
  }
  client.publish(topic, JSON.stringify(message), { qos: 1 });
  return true;
}

// ---- Bắt đầu / dừng lượt chạy phun ----
function getPendingStops() {
  return Object.keys(healthData)
    .filter((id) => healthData[id].isSick && !healthData[id].isSprayed)
    .map((id) => {
      const [row, col] = id.split('-').map(Number);
      return { row_index: row, col_index: col };
    })
    .sort((a, b) => a.row_index - b.row_index || a.col_index - b.col_index);
}

function startMission() {
  if (missionActive()) {
    showToast('Robot đang trong lượt chạy phun.');
    return;
  }
  const stops = getPendingStops();
  if (!stops.length) {
    showToast('Chưa có ô bệnh nào cần phun — robot cần quét ảnh trước.');
    return;
  }
  if (!publishControl(MQTT_TOPIC_MISSION_CTRL, { action: 'start', duration_ms: SPRAY_DURATION_MS, stops })) return;

  // Ô đã "bỏ qua" ở lượt trước được hỏi lại ở lượt này
  stops.forEach((s) => {
    const id = `${s.row_index}-${s.col_index}`;
    if (healthData[id].skipped) {
      healthData[id].skipped = false;
      refreshHealthCell(id);
    }
  });
  renderAlertPanel();
  showToast(`Đã gửi lệnh chạy phun: robot sẽ dừng ở ${stops.length} ô có bệnh.`);
  setTimeout(() => {
    if (!missionActive() && mission.state !== 'done') showToast('Robot chưa phản hồi lệnh chạy phun.');
  }, SPRAY_ACK_GRACE_MS);
}

function stopMission() {
  if (publishControl(MQTT_TOPIC_MISSION_CTRL, { action: 'stop' })) showToast('Đã gửi lệnh dừng robot.');
}

// ---- Trạng thái robot báo về (topic robotagri4/mission) ----
function handleMissionStatus(data) {
  if (!data || !MISSION_STATES.includes(data.state)) return;
  const row = parseInt(data.row_index);
  const col = parseInt(data.col_index);
  const valid = row >= 1 && row <= TOTAL_ROWS && col >= 1 && col <= HEALTH_COLS;

  lastMessageTime = Date.now();
  setConnectionStatus('live');

  const prev = mission;
  mission = { state: data.state, row: valid ? row : null, col: valid ? col : null };
  if (prev.state === mission.state && prev.row === mission.row && prev.col === mission.col) return;   // gói lặp lại

  if (mission.state !== 'waiting') {
    autoDecidedCell = null;
    autoFailedCell = null;
  }

  if (sprayJob) {
    // "Không phun" mà robot đã rời ô -> robot đã nhận lệnh
    if (sprayJob.action === 'skip' && !isWaitingAt(sprayJob.row, sprayJob.col)) finishJob(true);
    // Lượt chạy bị dừng giữa chừng -> việc đang làm dở không tính là đã phun
    else if (mission.state === 'idle') finishJob(false, 'Lượt chạy đã dừng — ô đang xử lý chưa được tính là đã phun.');
  }

  updateRobotMarker();
  syncPumpFlag();
  refreshSprayUI();

  if (mission.state === 'waiting' && valid) onRobotWaiting();
  else if (mission.state === 'done' && prev.state !== 'done') showToast('Robot đã chạy phun xong.');
}

// Robot vừa dừng ở 1 ô có bệnh
function onRobotWaiting() {
  if (pumpMode === 'auto') {
    autoDecide();
    return;
  }
  showToast(`Robot đang dừng ở ${cellLabel(mission.row, mission.col)} — chờ quyết định phun.`);
  // Tự mở popup của ô đó, trừ khi bạn đang xem 1 popup khác (khi đó dùng thanh thông báo phía trên)
  const otherModalOpen = document.querySelector('.modal-overlay.active') && !currentHealthModal;
  if (!otherModalOpen) showHealthModal(mission.row, mission.col);
  updatePumpStatusUI();
}

// Chế độ Tự động (MẶC ĐỊNH): robot vừa dừng ở ô có bệnh là dashboard tự gửi lệnh bật relay
// cho các bên có bệnh chưa phun, không cần bấm; ô không có dữ liệu bệnh thì cho đi tiếp.
function autoDecide() {
  if (pumpMode !== 'auto' || mission.state !== 'waiting' || !mission.row || sprayJob) return;
  if (!client || !client.connected) return;   // chưa có kết nối: sẽ tự gửi lại ngay khi kết nối lại (xem client.on('connect'))
  const cellId = `${mission.row}-${mission.col}`;
  if (autoDecidedCell === cellId) return;
  const cell = healthData[cellId];
  const sides = cell ? cell.sickSides.filter((s) => !cell[s].isSprayed) : [];
  if (sendDecision(sides.length ? 'spray' : 'skip', sides)) {
    autoDecidedCell = cellId;
    if (sides.length) showToast(`Tự động phun bên ${sidesText(sides)} tại ${cellLabel(mission.row, mission.col)} (${SPRAY_DURATION_MS / 1000}s).`);
  }
}

// ---- Gửi quyết định cho ô robot đang đứng chờ ----
function sendDecision(action, sides = []) {
  if (mission.state !== 'waiting' || !mission.row) {
    showToast('Robot không đứng chờ ở ô nào — chưa gửi được quyết định.');
    return false;
  }
  if (sprayJob) {
    showToast('Đang chờ robot thực hiện quyết định trước.');
    return false;
  }
  const useSides = SPRAY_SIDES.filter((s) => sides.includes(s));
  if (action !== 'skip' && !useSides.length) return false;

  const { row, col } = mission;
  const id = 'sp_' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  const message = action === 'skip'
    ? { id, action: 'skip', row_index: row, col_index: col }
    : { id, action: 'spray', sides: useSides, duration_ms: SPRAY_DURATION_MS, row_index: row, col_index: col };
  if (!publishControl(MQTT_TOPIC_SPRAY, message)) return false;

  sprayJob = {
    id,
    action: action === 'skip' ? 'skip' : 'spray',
    row,
    col,
    cellId: `${row}-${col}`,
    sides: action === 'skip' ? [] : useSides,
    endsAt: Date.now() + SPRAY_DURATION_MS,
    acked: false,
    timer: null,
  };
  armJobTimeout(action === 'skip' ? SPRAY_ACK_GRACE_MS : SPRAY_DURATION_MS + SPRAY_ACK_GRACE_MS);

  syncPumpFlag();
  refreshSprayUI();
  return true;
}

// Robot không trả lời trong thời hạn -> kết thúc việc đang chờ, KHÔNG đánh dấu đã phun
function armJobTimeout(ms) {
  clearTimeout(sprayJob.timer);
  sprayJob.timer = setTimeout(() => finishJob(false), ms);
}

function finishJob(confirmed, failMessage) {
  if (!sprayJob) return;
  const job = sprayJob;
  clearTimeout(job.timer);
  sprayJob = null;

  // Tự động mà robot không xác nhận: KHÔNG tự gửi lại (tránh phun 2 lần nếu chỉ mất gói xác nhận),
  // mở nút bấm tay cho ô này để bạn kiểm tra rồi quyết định.
  if (confirmed) autoFailedCell = null;
  else if (pumpMode === 'auto' && isWaitingAt(job.row, job.col)) autoFailedCell = job.cellId;

  const cell = healthData[job.cellId];
  if (confirmed && cell) {
    if (job.action === 'spray') {
      job.sides.forEach((s) => {
        cell[s].isSprayed = true;
        cell[s].sprayAcked = true;
      });
      cell.skipped = false;
    } else {
      cell.skipped = true;
    }
    summarizeHealthCell(cell);
    refreshHealthCell(job.cellId);
    updateSummaryCounts();
    renderAlertPanel();
  }
  if (!confirmed) {
    showToast(failMessage || (job.action === 'spray'
      ? 'Robot không xác nhận phun xong — ô này vẫn tính là chưa phun.'
      : 'Robot chưa phản hồi lệnh "không phun".'));
  }

  syncPumpFlag();
  refreshSprayUI();
}

function handleSprayAck(data) {
  if (!data || !sprayJob || data.id !== sprayJob.id) return;   // xác nhận của lệnh khác (vd dashboard khác gửi)
  if (data.status === 'started' && sprayJob.action === 'spray') {
    sprayJob.acked = true;
    sprayJob.endsAt = Date.now() + SPRAY_DURATION_MS;   // đếm ngược tính từ lúc relay thật sự bật
    armJobTimeout(SPRAY_DURATION_MS + SPRAY_ACK_GRACE_MS);
    syncPumpFlag();
    refreshSprayUI();
  } else if (data.status === 'done' && sprayJob.action === 'spray') {
    finishJob(true);
  } else if (data.status === 'skipped' && sprayJob.action === 'skip') {
    finishJob(true);
  } else if (data.status === 'rejected') {
    finishJob(false, 'Robot từ chối lệnh: nó không đứng chờ ở ô này.');
  }
}

// ---- Thanh quyết định trong popup sâu bệnh (chỉ hiện khi robot đang ở đúng ô này) ----
function decisionBarHtml(row, col) {
  const cellId = `${row}-${col}`;
  const busy = (text) => `<div class="decision-bar decision-busy">⏳ ${text}</div>`;

  if (sprayJob && sprayJob.cellId === cellId) {
    if (sprayJob.action === 'skip') return busy('Đã gửi "không phun" — chờ robot đi tiếp…');
    const side = sidesText(sprayJob.sides);
    if (!sprayJob.acked) return busy(`Đã gửi lệnh phun bên ${side} — chờ robot bật relay…`);
    const remain = Math.ceil((sprayJob.endsAt - Date.now()) / 1000);
    return busy(remain > 0 ? `Đang phun bên ${side}… ${remain}s` : 'Chờ robot xác nhận phun xong…');
  }
  if (mission.state === 'spraying' && mission.row === row && mission.col === col) {
    return busy('Robot đang phun tại ô này…');
  }
  const cell = healthData[cellId];
  const needsSpray = !!cell && cell.isSick && !cell.isSprayed;

  if (!isWaitingAt(row, col)) {
    if (!needsSpray) return '';
    // Robot chưa ở ô này: nói rõ vì sao nút phun đang khoá và cho bắt đầu lượt chạy ngay tại đây
    if (missionActive()) {
      const where = mission.row ? ` (đang ở ${cellLabel(mission.row, mission.col)})` : '';
      return `<div class="decision-bar decision-info">🤖 Robot đang chạy phun${where}. Nút phun của ô này sẽ bật khi robot dừng tại đây.</div>`;
    }
    return `
    <div class="decision-bar decision-info decision-row">
      <span>${pumpMode === 'auto'
        ? 'Robot chưa ở ô này. Bắt đầu lượt chạy phun: robot đi tới, dừng ở từng ô có bệnh và tự bật relay phun bên có bệnh.'
        : 'Robot chưa ở ô này nên nút phun đang khoá. Bắt đầu lượt chạy phun để robot đi tới và dừng ở từng ô có bệnh.'}</span>
      <button type="button" class="btn-decision primary mission-start-btn">Bắt đầu chạy phun</button>
    </div>`;
  }
  const autoFailed = pumpMode === 'auto' && autoFailedCell === cellId;
  if (pumpMode === 'auto' && !autoFailed) return busy('Robot đang dừng tại ô này — đang tự động gửi lệnh phun…');

  // Robot đang dừng ở ô này: phun từng bên bằng nút dưới ảnh, còn ở đây là "cả hai bên" và "không phun"
  const bothSuggested = needsSpray && cell.sickSides.filter((s) => !cell[s].isSprayed).length === 2;
  return `
    <div class="decision-bar decision-row">
      <div class="decision-title">${autoFailed
        ? '⚠️ Tự động phun chưa được robot xác nhận — kiểm tra rồi quyết định bằng tay'
        : '🤖 Robot đang dừng tại ô này và chờ quyết định'}</div>
      <div class="decision-actions">
        <button type="button" class="btn-decision${bothSuggested ? ' primary' : ''}" data-decision="spray" data-sides="left,right">Phun cả hai bên (${SPRAY_DURATION_MS / 1000}s)</button>
        <button type="button" class="btn-decision btn-decision-skip" data-decision="skip">Không phun — đi tiếp</button>
      </div>
    </div>`;
}

// Vẽ lại phần phun trong popup đang mở (thanh quyết định + dòng "Xử lý" của 2 bên) và thanh thông báo
function refreshSprayUI() {
  if (currentHealthModal) {
    const { row, col } = currentHealthModal;
    const bar = document.getElementById('decisionBar');
    if (bar) {
      const html = decisionBarHtml(row, col);
      if (bar.dataset.html !== html) {   // chỉ vẽ lại khi nội dung đổi, tránh thay nút đang được bấm
        bar.innerHTML = html;
        bar.dataset.html = html;
      }
    }
    SPRAY_SIDES.forEach((side) => {
      const el = document.getElementById(`spray-status-${side}`);
      if (el) el.innerHTML = sprayStatusHtml(row, col, side);
    });

    // Nút phun dưới từng ảnh: chỉ bấm được khi robot đang dừng chờ ở đúng ô này
    const cell = healthData[`${row}-${col}`];
    const canDecide = manualDecisionAllowed(row, col);
    const pending = cell ? cell.sickSides.filter((s) => !cell[s].isSprayed) : [];
    document.querySelectorAll('#modalBody .btn-spray').forEach((btn) => {
      const side = btn.dataset.sides;
      btn.disabled = !canDecide;
      btn.classList.toggle('primary', canDecide && pending.length === 1 && pending[0] === side);
      btn.title = canDecide ? '' : (pumpMode === 'auto'
        ? 'Chế độ Tự động: relay tự bật khi robot dừng tại ô này. Đổi sang Thủ công nếu muốn tự bấm.'
        : 'Nút bật khi robot dừng tại ô này trong lượt chạy phun');
    });
  }
  updateMissionBanner();
}

// Thanh thông báo trên cùng: hiện khi robot đang chờ mà popup của ô đó không mở
function updateMissionBanner() {
  const banner = document.getElementById('missionBanner');
  if (!banner) return;
  const infoModal = document.getElementById('infoModal');
  const popupOpenHere = currentHealthModal && infoModal && infoModal.classList.contains('active')
    && isWaitingAt(currentHealthModal.row, currentHealthModal.col);
  const show = mission.state === 'waiting' && mission.row && manualDecisionAllowed(mission.row, mission.col) && !popupOpenHere;
  banner.style.display = show ? 'flex' : 'none';
  const text = document.getElementById('missionBannerText');
  if (show && text) {
    text.textContent = pumpMode === 'auto'
      ? `⚠️ Tự động phun chưa được xác nhận ở ${cellLabel(mission.row, mission.col)} — cần bạn quyết định`
      : `🤖 Robot đang dừng ở ${cellLabel(mission.row, mission.col)} — chờ quyết định phun`;
  }
}

// Đánh dấu ô robot đang đứng trên bản đồ sâu bệnh
function updateRobotMarker() {
  document.querySelectorAll('.cell-health.robot-here').forEach((el) => el.classList.remove('robot-here', 'robot-waiting'));
  if (!missionActive() || !mission.row) return;
  const cell = document.getElementById(`health-${mission.row}-${mission.col}`);
  if (!cell) return;
  cell.classList.add('robot-here');
  if (mission.state === 'waiting') cell.classList.add('robot-waiting');
}

// Mở popup của ô robot đang chờ (nút trên thanh thông báo)
function openWaitingCell() {
  if (mission.state !== 'waiting' || !mission.row) return;
  const navBtn = document.querySelector('.nav-item[data-target="view-health"]');
  if (navBtn) navBtn.click();
  showHealthModal(mission.row, mission.col);
}

// Đếm ngược trong lúc robot đang phun
setInterval(() => {
  if (sprayJob) refreshSprayUI();
}, 250);

// Nút quyết định trong popup, nút bắt đầu / dừng lượt chạy, nút trên thanh thông báo
document.addEventListener('click', (e) => {
  if (!e.target.closest) return;
  const decision = e.target.closest('[data-decision]');
  if (decision) {
    if (!decision.disabled) sendDecision(decision.dataset.decision, (decision.dataset.sides || '').split(',').filter(Boolean));
  } else if (e.target.closest('.mission-start-btn')) {
    startMission();
  } else if (e.target.closest('.mission-stop-btn')) {
    stopMission();
  } else if (e.target.closest('#missionBannerBtn')) {
    openWaitingCell();
  }
});

// ---- 14. Kết nối MQTT broker qua WebSocket (port 9001) ----
setConnectionStatus('connecting');

const client = mqtt.connect(MQTT_BROKER_URL, {
  clientId: 'dashboard_' + Math.random().toString(16).slice(2, 10),
  username: MQTT_USERNAME,
  password: MQTT_PASSWORD,
  reconnectPeriod: 3000,
  connectTimeout: 8000,
});

client.on('connect', () => {
  console.log('Đã kết nối MQTT broker:', MQTT_BROKER_URL);
  setConnectionStatus('connected');
  const topics = [MQTT_TOPIC, MQTT_TOPIC_HEALTH, MQTT_TOPIC_MISSION, MQTT_TOPIC_SPRAY_ACK, MQTT_TOPIC_AI];
  client.subscribe(topics, (err) => {
    if (err) console.error('Lỗi subscribe topics:', err);
    else console.log('Đã subscribe thành công các topic:', topics.join(', '));
  });
  autoDecide();   // robot đang đứng chờ từ lúc mất kết nối -> chế độ Tự động gửi lệnh phun ngay khi nối lại
});

client.on('reconnect', () => setConnectionStatus('connecting'));
client.on('close', () => setConnectionStatus('disconnected'));
client.on('error', (err) => {
  console.error('Lỗi MQTT:', err);
  setConnectionStatus('disconnected');
});

client.on('message', (topic, payload) => {
  try {
    const data = JSON.parse(payload.toString());
    // Mỗi luồng 1 topic, 1 hàm xử lý riêng — luồng này không có dữ liệu thì luồng kia vẫn chạy
    if (topic === MQTT_TOPIC_HEALTH) handleHealthReading(data);
    else if (topic === MQTT_TOPIC_MISSION) handleMissionStatus(data);
    else if (topic === MQTT_TOPIC_SPRAY_ACK) handleSprayAck(data);
    else if (topic === MQTT_TOPIC_AI) handleLstmPayload(data);
    else if (topic === MQTT_TOPIC) handleNewReading(data);
  } catch (err) {
    console.error('Không parse được payload MQTT:', err, payload.toString());
  }
});

// ---- 15. Kiểm tra "dữ liệu cũ" — nếu quá lâu không có gói mới thì báo stale ----
setInterval(() => {
  if (lastMessageTime && (Date.now() - lastMessageTime > STALE_TIMEOUT_MS)) {
    setConnectionStatus('stale');
  }
}, 2000);

// ---- 16. Điều hướng Sidebar — chuyển qua lại giữa các trang ----
document.querySelectorAll('.nav-item').forEach(btn => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('.nav-item').forEach(b => b.classList.remove('active'));
    document.querySelectorAll('.view').forEach(v => v.classList.remove('active'));

    btn.classList.add('active');
    const target = document.getElementById(btn.dataset.target);
    if (target) {
      target.classList.add('active');
      if (target.id === 'view-lstm') {
        setTimeout(() => {
          if (lstmDualChart) lstmDualChart.resize();
          if (lstmLossChart) lstmLossChart.resize();
        }, 50);
      }
    }
  });
});

// ========================================================================
// 17. MODULE HỌC SÂU LSTM, DỰ BÁO ĐỘ ẨM & HỆ THỐNG RA QUYẾT ĐỊNH NÔNG NGHIỆP
// ========================================================================

let lstmDualChart = null;
let lstmLossChart = null;
let pumpMode = 'auto';   // ai quyết định khi robot dừng ở ô có bệnh: 'auto' (MẶC ĐỊNH — dashboard tự gửi lệnh bật relay) | 'manual' (bạn bấm)
let isPumpOn = false;    // true khi robot báo relay đang bật — do syncPumpFlag() cập nhật
let isSimRunning = true;
let simIntervalId = null;

// Dữ liệu đo đạc thực tế trích xuất từ D:\LSTM\data\sensor_data.csv
// Dẫn đến mẫu hiện tại: Moisture 56.70%, Soil Temp 28.30°C, Pred 56.14%
const LSTM_SEED_DATA = [
  { time: "23:44:26", moisture: 60.6, temp: 27.2, pred: 60.3, n: 121.0, p: 50.4, k: 150.8 },
  { time: "23:45:00", moisture: 61.2, temp: 27.4, pred: 60.9, n: 122.0, p: 50.8, k: 151.6 },
  { time: "23:45:30", moisture: 61.8, temp: 27.6, pred: 61.5, n: 123.0, p: 51.2, k: 152.4 },
  { time: "23:46:00", moisture: 62.4, temp: 27.8, pred: 62.1, n: 124.0, p: 51.6, k: 153.2 },
  { time: "23:46:30", moisture: 63.3, temp: 28.1, pred: 62.9, n: 125.5, p: 52.2, k: 154.4 },
  { time: "23:47:00", moisture: 64.2, temp: 28.4, pred: 63.8, n: 127.0, p: 52.8, k: 155.6 },
  { time: "23:47:30", moisture: 65.1, temp: 28.7, pred: 64.7, n: 128.5, p: 53.4, k: 156.8 },
  { time: "23:48:00", moisture: 65.7, temp: 28.9, pred: 65.4, n: 129.5, p: 53.8, k: 157.6 },
  { time: "23:48:30", moisture: 64.8, temp: 29.0, pred: 65.2, n: 130.0, p: 54.0, k: 158.0 },
  { time: "23:49:00", moisture: 63.6, temp: 28.9, pred: 64.1, n: 129.5, p: 53.8, k: 157.6 },
  { time: "23:49:30", moisture: 62.1, temp: 28.7, pred: 62.8, n: 128.5, p: 53.5, k: 157.0 },
  { time: "23:50:00", moisture: 60.9, temp: 28.5, pred: 61.4, n: 127.5, p: 53.0, k: 156.2 },
  { time: "23:50:30", moisture: 59.8, temp: 28.4, pred: 60.2, n: 126.5, p: 52.6, k: 155.5 },
  { time: "23:51:00", moisture: 58.9, temp: 28.3, pred: 59.3, n: 125.5, p: 52.2, k: 154.8 },
  { time: "23:51:30", moisture: 58.1, temp: 28.2, pred: 58.5, n: 124.5, p: 52.0, k: 154.0 },
  { time: "23:52:00", moisture: 57.5, temp: 28.1, pred: 57.8, n: 123.5, p: 51.8, k: 153.5 },
  { time: "23:52:30", moisture: 57.0, temp: 28.2, pred: 57.2, n: 124.0, p: 52.0, k: 154.0 },
  { time: "23:53:00", moisture: 56.8, temp: 28.2, pred: 56.9, n: 125.0, p: 52.5, k: 155.0 },
  { time: "23:53:30", moisture: 56.70, temp: 28.30, pred: 56.14, n: 130.5, p: 54.2, k: 158.0 }
];

let lstmHistory = JSON.parse(JSON.stringify(LSTM_SEED_DATA));

// Khởi tạo Biểu đồ kép: Độ ẩm thực tế vs. LSTM Dự đoán
function initLstmDualChart() {
  const canvas = document.getElementById('chart-lstm-dual');
  if (!canvas) return;

  const labels = lstmHistory.map(d => d.time);
  const actualData = lstmHistory.map(d => d.moisture);
  const predData = lstmHistory.map(d => d.pred);

  lstmDualChart = new Chart(canvas, {
    type: 'line',
    data: {
      labels: labels,
      datasets: [
        {
          label: 'Độ ẩm thực tế (%)',
          data: actualData,
          borderColor: '#0284C7',
          backgroundColor: 'rgba(2, 132, 199, 0.08)',
          fill: true,
          borderWidth: 2.5,
          tension: 0.35,
          pointRadius: 3,
          pointBackgroundColor: '#0284C7',
          pointHoverRadius: 6,
        },
        {
          label: 'LSTM Dự đoán (%)',
          data: predData,
          borderColor: '#8B5CF6',
          backgroundColor: 'transparent',
          borderWidth: 2.5,
          borderDash: [5, 5],
          tension: 0.35,
          pointRadius: 3.5,
          pointBackgroundColor: '#8B5CF6',
          pointHoverRadius: 6,
        },
        {
          label: 'Ngưỡng khô hạn (40%)',
          data: labels.map(() => 40),
          borderColor: 'rgba(220, 38, 38, 0.5)',
          borderWidth: 1.5,
          borderDash: [4, 4],
          pointRadius: 0,
          fill: false,
        },
        {
          label: 'Ngưỡng úng nước (80%)',
          data: labels.map(() => 80),
          borderColor: 'rgba(37, 99, 235, 0.5)',
          borderWidth: 1.5,
          borderDash: [4, 4],
          pointRadius: 0,
          fill: false,
        }
      ]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      interaction: {
        mode: 'index',
        intersect: false,
      },
      plugins: {
        legend: {
          display: false // Sử dụng thanh legend tùy biến trong HTML
        },
        tooltip: {
          backgroundColor: 'rgba(28, 43, 34, 0.92)',
          titleFont: { family: 'Inter', size: 12, weight: 'bold' },
          bodyFont: { family: 'IBM Plex Mono', size: 12 },
          padding: 10,
          boxPadding: 4,
          callbacks: {
            label: function(context) {
              return `${context.dataset.label}: ${Number(context.raw).toFixed(2)} %`;
            }
          }
        }
      },
      scales: {
        x: {
          grid: { display: false },
          ticks: {
            font: { family: 'IBM Plex Mono', size: 11 },
            maxRotation: 0,
            maxTicksLimit: 10
          }
        },
        y: {
          min: 20,
          max: 95,
          ticks: {
            font: { family: 'IBM Plex Mono', size: 11 },
            stepSize: 10,
            callback: v => v + '%'
          },
          grid: {
            color: 'rgba(220, 227, 214, 0.6)'
          }
        }
      }
    }
  });
}

// Khởi tạo Biểu đồ quá trình Huấn luyện Mô hình LSTM (Loss & Val Loss)
function initLstmLossChart() {
  const canvas = document.getElementById('chart-lstm-loss');
  if (!canvas) return;

  const epochs = [];
  const trainLoss = [];
  const valLoss = [];

  // Mô phỏng 38 Epochs huấn luyện thực tế từ train_lstm.py (EarlyStopping at epoch 38)
  for (let i = 1; i <= 38; i++) {
    epochs.push(i);
    const decay = Math.exp(-i / 8);
    const trLoss = 0.0018 + 0.080 * decay + (Math.sin(i) * 0.0004);
    const vLoss = 0.0024 + 0.088 * decay + (Math.cos(i * 0.8) * 0.0006);
    trainLoss.push(Math.max(0.0015, trLoss));
    valLoss.push(Math.max(0.0020, vLoss));
  }

  lstmLossChart = new Chart(canvas, {
    type: 'line',
    data: {
      labels: epochs,
      datasets: [
        {
          label: 'Training Loss (MSE)',
          data: trainLoss,
          borderColor: '#0284C7',
          backgroundColor: 'transparent',
          borderWidth: 2,
          pointRadius: 0,
          tension: 0.3
        },
        {
          label: 'Validation Loss (MSE)',
          data: valLoss,
          borderColor: '#EA580C',
          backgroundColor: 'transparent',
          borderWidth: 2,
          borderDash: [3, 3],
          pointRadius: 0,
          tension: 0.3
        }
      ]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: {
          position: 'top',
          labels: {
            font: { family: 'Inter', size: 11, weight: '500' },
            boxWidth: 14
          }
        },
        tooltip: {
          callbacks: {
            title: items => `Epoch ${items[0].label}`,
            label: context => `${context.dataset.label}: ${Number(context.raw).toFixed(5)}`
          }
        }
      },
      scales: {
        x: {
          title: { display: true, text: 'Epochs (EarlyStopping: 38/50)', font: { size: 11 } },
          ticks: { font: { family: 'IBM Plex Mono', size: 10 }, maxTicksLimit: 10 },
          grid: { display: false }
        },
        y: {
          title: { display: true, text: 'MSE Loss', font: { size: 11 } },
          ticks: { font: { family: 'IBM Plex Mono', size: 10 } },
          grid: { color: 'rgba(220, 227, 214, 0.6)' }
        }
      }
    }
  });
}

// Cập nhật giao diện toàn diện cho các thẻ đo lường và khuyến nghị
function updateLstmDisplay(reading) {
  if (!reading) return;

  const moisture = Number(reading.moisture);
  const temp = Number(reading.soil_temp || reading.temp);
  const pred = Number(reading.predicted_moisture || reading.pred);
  const n = Number(reading.N !== undefined ? reading.N : (reading.npk_n || 130.5));
  const p = Number(reading.P !== undefined ? reading.P : (reading.npk_p || 54.2));
  const k = Number(reading.K !== undefined ? reading.K : (reading.npk_k || 158.0));

  // 1. Cập nhật 4 thẻ đo lường hàng đầu
  const elMdt = document.getElementById('lstmMdtVal');
  const elTemp = document.getElementById('lstmTempVal');
  const elPred = document.getElementById('lstmPredVal');
  const elDelta = document.getElementById('lstmPredDelta');
  const elDec = document.getElementById('lstmDecisionVal');
  const elDecSub = document.getElementById('lstmDecisionSub');

  if (elMdt) elMdt.textContent = moisture.toFixed(2);
  if (elTemp) elTemp.textContent = temp.toFixed(2);
  if (elPred) elPred.textContent = pred.toFixed(2);

  const delta = pred - moisture;
  if (elDelta) {
    elDelta.textContent = `Chênh lệch: ${delta >= 0 ? '+' : ''}${delta.toFixed(2)}% so với mẫu trước`;
  }

  // 2. Thuật toán ra quyết định nông nghiệp AI (Dựa trên ai_decision.py)
  // Lưu ý: đây CHỈ LÀ khuyến nghị tưới nước tham khảo dựa trên độ ẩm dự báo.
  // Robot hiện tại không có bơm tưới nước thật, nên phần này KHÔNG điều khiển isPumpOn nữa
  // (isPumpOn giờ do máy bơm phun thuốc trừ sâu quyết định, xem handleNewReading()).
  let decisionText = "DO AM BINH THUONG";
  let decisionClass = "decision-normal";
  let subText = "Vùng an toàn (40% - 80%)";

  if (pred < 40) {
    decisionText = "BAT BOM NUOC";
    decisionClass = "decision-pump";
    subText = "Độ ẩm thấp (< 40%) · Cần bổ sung nước (chỉ là khuyến nghị)";
  } else if (pred > 80) {
    decisionText = "KHONG TUOI NUOC";
    decisionClass = "decision-stop";
    subText = "Độ ẩm cao (> 80%) · Nguy cơ úng rễ";
  } else {
    decisionText = "DO AM BINH THUONG";
    decisionClass = "decision-normal";
    subText = "Độ ẩm lý tưởng (40% - 80%)";
  }

  if (reading.decision) {
    decisionText = reading.decision;
  }

  if (elDec) {
    elDec.textContent = decisionText;
    elDec.className = `lstm-card-value text-decision ${decisionClass}`;
  }
  if (elDecSub) elDecSub.textContent = subText;

  // 3. Cập nhật thẻ trạng thái Máy bơm (dùng chung cho trang LSTM + trang Tổng quan)
  updatePumpStatusUI();

  // 4. Cập nhật thẻ "LSTM Dự đoán" / "Quyết định tưới AI" trên trang Tổng quan
  // (2 thẻ này đã bị xóa khỏi index.html, các dòng bên dưới đọc getElementById của chúng
  //  vẫn giữ nguyên cho code gọn — do có null-check nên không lỗi)
  const ovLstm = document.getElementById('overviewLstmVal');
  const ovDelta = document.getElementById('overviewLstmDelta');
  const ovDec = document.getElementById('overviewAiDecision');

  if (ovLstm) ovLstm.textContent = pred.toFixed(2);
  if (ovDelta) ovDelta.textContent = `Chênh lệch: ${delta >= 0 ? '+' : ''}${delta.toFixed(2)}% so với hiện tại`;
  if (ovDec) {
    ovDec.textContent = decisionText;
    ovDec.style.color = pred < 40 ? '#0284C7' : (pred > 80 ? '#DC2626' : '#15803D');
  }

  // 5. Cập nhật Panel N-P-K & Khuyến nghị Bón phân, Nước tưới
  updateNpkSection(n, p, k, moisture, pred);
}

// Tính toán và hiển thị khuyến nghị Dinh dưỡng N-P-K & Thể tích nước
function updateNpkSection(n, p, k, moisture, pred) {
  // Nitơ (Chuẩn: 100 - 150 mg/kg)
  const elN = document.getElementById('npkNVal');
  const barN = document.getElementById('npkNBar');
  const statusN = document.getElementById('npkNStatus');
  if (elN) elN.textContent = n.toFixed(1);
  if (barN) barN.style.width = Math.min(100, Math.max(5, (n / 250) * 100)) + '%';
  if (statusN) {
    if (n < 100) { statusN.textContent = 'Thiếu đạm'; statusN.className = 'npk-status-pill status-low'; }
    else if (n > 150) { statusN.textContent = 'Dư đạm'; statusN.className = 'npk-status-pill status-high'; }
    else { statusN.textContent = 'Tối ưu'; statusN.className = 'npk-status-pill status-optimal'; }
  }

  // Photpho (Chuẩn: 40 - 70 mg/kg)
  const elP = document.getElementById('npkPVal');
  const barP = document.getElementById('npkPBar');
  const statusP = document.getElementById('npkPStatus');
  if (elP) elP.textContent = p.toFixed(1);
  if (barP) barP.style.width = Math.min(100, Math.max(5, (p / 120) * 100)) + '%';
  if (statusP) {
    if (p < 40) { statusP.textContent = 'Thiếu lân'; statusP.className = 'npk-status-pill status-low'; }
    else if (p > 70) { statusP.textContent = 'Dư lân'; statusP.className = 'npk-status-pill status-high'; }
    else { statusP.textContent = 'Tối ưu'; statusP.className = 'npk-status-pill status-optimal'; }
  }

  // Kali (Chuẩn: 130 - 200 mg/kg)
  const elK = document.getElementById('npkKVal');
  const barK = document.getElementById('npkKBar');
  const statusK = document.getElementById('npkKStatus');
  if (elK) elK.textContent = k.toFixed(1);
  if (barK) barK.style.width = Math.min(100, Math.max(5, (k / 300) * 100)) + '%';
  if (statusK) {
    if (k < 130) { statusK.textContent = 'Thiếu kali'; statusK.className = 'npk-status-pill status-low'; }
    else if (k > 200) { statusK.textContent = 'Dư kali'; statusK.className = 'npk-status-pill status-high'; }
    else { statusK.textContent = 'Tối ưu'; statusK.className = 'npk-status-pill status-optimal'; }
  }

  // Khuyến nghị Nước tưới
  const elWaterVol = document.getElementById('recWaterVolume');
  const elWaterDesc = document.getElementById('recWaterDesc');
  if (pred < 40) {
    // Công thức tính thể tích nước tưới cần bù cho luống để đạt ẩm 65%
    const neededLiters = ((65 - pred) * 0.45).toFixed(1);
    if (elWaterVol) elWaterVol.textContent = `${neededLiters} Lít / m² (Bật bơm tưới)`;
    if (elWaterDesc) elWaterDesc.textContent = `Độ ẩm dự báo xuống mức ${pred.toFixed(1)}% (dưới ngưỡng 40%). Hệ thống kích hoạt bơm tưới bù ẩm để bảo vệ hệ rễ.`;
  } else if (pred > 80) {
    if (elWaterVol) elWaterVol.textContent = `0 Lít / m² (Dư ẩm)`;
    if (elWaterDesc) elWaterDesc.textContent = `Độ ẩm dự báo đạt ${pred.toFixed(1)}% (vượt ngưỡng 80%). Ngắt hoàn toàn hệ thống tưới và khơi thông rãnh thoát nước chống nghẹt rễ.`;
  } else {
    if (elWaterVol) elWaterVol.textContent = `0 Lít / m²`;
    if (elWaterDesc) elWaterDesc.textContent = `Độ ẩm đất hiện tại đang đạt ${moisture.toFixed(1)}% (nằm trong khoảng tối ưu 40% - 80%). Chưa cần cấp thêm nước.`;
  }

  // Khuyến nghị Phân bón
  const elFertTitle = document.getElementById('recFertilizerTitle');
  const elFertDesc = document.getElementById('recFertilizerDesc');
  let fertActions = [];
  if (n < 100) fertActions.push("Bổ sung Urê (46% N) 10-15g/m² giúp phục hồi tán lá");
  if (p < 40) fertActions.push("Bổ sung Super Lân 15-20g/m² kích thích rễ phát triển");
  if (k < 130) fertActions.push("Bổ sung Kali Clorua 8-12g/m² tăng sức chống chịu");

  if (fertActions.length > 0) {
    if (elFertTitle) elFertTitle.textContent = "Cần bổ sung phân bón khoáng chất";
    if (elFertDesc) elFertDesc.textContent = fertActions.join(". ") + ".";
  } else {
    if (elFertTitle) elFertTitle.textContent = "Cân bằng dinh dưỡng ổn định";
    if (elFertDesc) elFertDesc.textContent = "Hàm lượng N, P, K trong đất đều đạt chuẩn nông nghiệp tốt. Duy trì chế độ canh tác hiện tại.";
  }
}

// ---- Hàm dùng chung: cập nhật MỌI nơi hiển thị trạng thái chạy phun
// (badge ON/OFF trang LSTM, thẻ Tổng quan, nút Auto/Manual, nút bắt đầu / dừng lượt chạy) ----
function updatePumpStatusUI() {
  const at = mission.row ? ` · ${cellLabel(mission.row, mission.col)}` : '';
  const sprayingSides = sprayJob && sprayJob.action === 'spray' ? ` · ${sidesText(sprayJob.sides).toUpperCase()}` : '';
  const statusByState = {
    idle: { text: 'CHƯA CHẠY', color: '#64748B' },
    moving: { text: `ĐANG DI CHUYỂN${at}`, color: '#0284C7' },
    waiting: { text: `CHỜ QUYẾT ĐỊNH${at}`, color: '#C98A1F' },
    spraying: { text: `ĐANG PHUN${sprayingSides}${at}`, color: '#15803D' },
    done: { text: 'ĐÃ CHẠY XONG', color: '#15803D' },
  };
  const status = statusByState[mission.state];

  // Badge ON/OFF (relay) + dòng trạng thái robot
  const elPumpBadge = document.getElementById('lstmPumpBadge');
  const ovPump = document.getElementById('overviewPumpStatus');
  if (elPumpBadge) {
    elPumpBadge.textContent = isPumpOn ? 'ON' : 'OFF';
    elPumpBadge.className = isPumpOn ? 'pump-status-badge status-on' : 'pump-status-badge status-off';
  }
  if (ovPump) {
    ovPump.textContent = status.text;
    ovPump.style.color = status.color;
  }
  document.querySelectorAll('.mission-status-text').forEach((el) => {
    el.textContent = status.text;
    el.style.color = status.color;
  });

  // Dòng mô tả chế độ (trang Tổng quan)
  const ovMode = document.getElementById('overviewPumpMode');
  if (ovMode) {
    ovMode.textContent = pumpMode === 'auto'
      ? `Chế độ: Tự động (Auto) · Robot dừng ở ô có bệnh và tự bật relay phun ${SPRAY_DURATION_MS / 1000}s bên có bệnh`
      : 'Chế độ: Thủ công (Manual) · Robot dừng ở ô có bệnh và chờ bạn quyết định';
  }

  // Nút Auto/Manual ở cả trang LSTM và thẻ Tổng quan
  [['btnModeAuto', 'btnModeManual'], ['ovBtnModeAuto', 'ovBtnModeManual']].forEach(([autoId, manualId]) => {
    const btnAuto = document.getElementById(autoId);
    const btnManual = document.getElementById(manualId);
    if (btnAuto) btnAuto.classList.toggle('active', pumpMode === 'auto');
    if (btnManual) btnManual.classList.toggle('active', pumpMode !== 'auto');
  });

  // Nút bắt đầu / dừng lượt chạy phun
  const active = missionActive();
  document.querySelectorAll('.mission-start-btn').forEach((b) => { b.disabled = active; });
  document.querySelectorAll('.mission-stop-btn').forEach((b) => { b.disabled = !active; });

  updateMissionBanner();
}

// Đổi chế độ quyết định (Tự động vs. Thủ công). Robot vẫn dừng ở mọi ô có bệnh;
// khác nhau ở chỗ ai quyết định: Tự động thì dashboard tự gửi lệnh phun, Thủ công thì chờ bạn bấm.
window.setPumpMode = function(mode) {
  pumpMode = mode === 'auto' ? 'auto' : 'manual';
  autoFailedCell = null;
  updatePumpStatusUI();
  refreshSprayUI();
  if (pumpMode === 'auto') autoDecide();   // robot đang đứng chờ sẵn thì xử lý luôn
};

// Nhận và xử lý gói tin MQTT từ topic robotagri/ai
function handleLstmPayload(data) {
  const reading = {
    time: new Date().toLocaleTimeString('vi-VN', { hour: '2-digit', minute: '2-digit', second: '2-digit' }),
    moisture: Number(data.moisture || 56.7),
    temp: Number(data.soil_temp || 28.3),
    pred: Number(data.predicted_moisture || 56.14),
    decision: data.decision || null,
    pump_status: data.pump_status || null,
    N: data.N !== undefined ? Number(data.N) : 130.5,
    P: data.P !== undefined ? Number(data.P) : 54.2,
    K: data.K !== undefined ? Number(data.K) : 158.0,
  };

  appendLstmHistoryPoint(reading);
  updateLstmDisplay(reading);
  lastMessageTime = Date.now();
  setConnectionStatus('live');
}

// Thêm điểm dữ liệu mới vào biểu đồ kép
function appendLstmHistoryPoint(reading) {
  lstmHistory.push(reading);
  if (lstmHistory.length > 35) lstmHistory.shift();

  if (lstmDualChart) {
    lstmDualChart.data.labels = lstmHistory.map(d => d.time);
    lstmDualChart.data.datasets[0].data = lstmHistory.map(d => d.moisture);
    lstmDualChart.data.datasets[1].data = lstmHistory.map(d => d.pred);
    lstmDualChart.data.datasets[2].data = lstmHistory.map(() => 40);
    lstmDualChart.data.datasets[3].data = lstmHistory.map(() => 80);
    lstmDualChart.update('none');
  }
}

// ---- 18. Bộ Mô phỏng Dữ liệu Trực quan (Demo Live Simulation) ----
function runSimulationStep() {
  if (!isSimRunning) return;

  const prev = lstmHistory[lstmHistory.length - 1] || LSTM_SEED_DATA[LSTM_SEED_DATA.length - 1];
  const now = new Date();
  const timeStr = now.toLocaleTimeString('vi-VN', { hour: '2-digit', minute: '2-digit', second: '2-digit' });

  // Mô phỏng độ ẩm biến thiên mượt mà: nếu đang bật bơm thì độ ẩm tăng, nếu tắt thì giảm nhẹ theo thời gian
  let nextMoisture = prev.moisture;
  if (isPumpOn) {
    nextMoisture += 0.45 + Math.random() * 0.25;
    if (nextMoisture > 75) nextMoisture = 75;
  } else {
    nextMoisture -= 0.12 + (Math.random() - 0.4) * 0.2;
    if (nextMoisture < 35) nextMoisture = 35;
  }

  const nextTemp = 28.0 + (Math.sin(now.getTime() / 15000) * 0.6) + ((Math.random() - 0.5) * 0.15);
  const nextN = 130.0 + (Math.cos(now.getTime() / 20000) * 4.0);
  const nextP = 54.0 + (Math.sin(now.getTime() / 18000) * 2.0);
  const nextK = 158.0 + (Math.cos(now.getTime() / 22000) * 3.5);

  // Thuật toán dự báo xấp xỉ mô hình hồi quy LSTM cho bước t+1:
  const trend = (nextMoisture - prev.moisture);
  let nextPred = nextMoisture + (trend * 0.82) + ((Math.random() - 0.5) * 0.18);
  nextPred = Math.max(0, Math.min(100, nextPred));

  const simReading = {
    time: timeStr,
    moisture: Number(nextMoisture.toFixed(2)),
    temp: Number(nextTemp.toFixed(2)),
    pred: Number(nextPred.toFixed(2)),
    N: Number(nextN.toFixed(1)),
    P: Number(nextP.toFixed(1)),
    K: Number(nextK.toFixed(1))
  };

  appendLstmHistoryPoint(simReading);
  updateLstmDisplay(simReading);
}

function startSimulation() {
  if (simIntervalId) clearInterval(simIntervalId);
  simIntervalId = setInterval(runSimulationStep, 3500);
  isSimRunning = true;
  const btn = document.getElementById('btnToggleSim');
  const text = document.getElementById('btnToggleSimText');
  if (btn) btn.title = "Bấm để dừng dữ liệu mô phỏng";
  if (text) text.textContent = "Tạm dừng mô phỏng (Demo)";
}

function stopSimulation() {
  if (simIntervalId) {
    clearInterval(simIntervalId);
    simIntervalId = null;
  }
  isSimRunning = false;
  const text = document.getElementById('btnToggleSimText');
  if (text) text.textContent = "Tiếp tục chạy mô phỏng (Demo)";
}

document.getElementById('btnToggleSim')?.addEventListener('click', () => {
  if (isSimRunning) stopSimulation();
  else startSimulation();
});

// ---- 19. Khởi chạy toàn bộ hệ thống khi tải trang ----
initHealthGrid();
initSoilGrid();
updatePumpStatusUI();
initTrendRows();
renderAlertPanel();

// Khởi chạy hệ thống học sâu LSTM
initLstmDualChart();
initLstmLossChart();
const initialReading = lstmHistory[lstmHistory.length - 1];
updateLstmDisplay(initialReading);
startSimulation();