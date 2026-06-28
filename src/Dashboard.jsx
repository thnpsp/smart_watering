import { useState, useEffect, useRef } from "react";
import mqtt from "mqtt";
import "./Dashboard.css";

// ===================================================
// MQTT CONFIG: ตั้งค่าการเชื่อมต่อ HiveMQ Cloud
// เปลี่ยนค่าเหล่านี้ให้ตรงกับ cluster ของคุณ
// ===================================================
const MQTT_CONFIG = {
  brokerUrl: "wss://8b975dc1b5ca421ab11977901d9c80c4.s1.eu.hivemq.cloud:8884/mqtt",
  options: {
    username: "test101",
    password: "Pp228382",
    clientId: "8b975dc1b5ca421ab11977901d9c80c4" + Math.random().toString(16).slice(2, 8), // ID ไม่ซ้ำกันแต่ละครั้ง
    clean: true,
    reconnectPeriod: 3000,  // พยายาม reconnect ทุก 3 วินาที เมื่อหลุด
    connectTimeout: 10000,  // timeout ถ้าเชื่อมต่อไม่ได้ใน 10 วินาที
  },
};

// ===================================================
// MQTT TOPICS: รายการ topic ทั้งหมดที่ subscribe/publish
//
// SUBSCRIBE (รับข้อมูลจากเซนเซอร์):
//   farm/sensors/moisture     → ความชื้นดินเฉลี่ยทุกโซน (%)
//   farm/sensors/temperature  → อุณหภูมิอากาศ (°C) จาก DHT22
//   farm/sensors/pressure     → แรงดันน้ำในท่อ (bar)
//   farm/sensors/flow         → ปริมาณน้ำสะสมวันนี้ (ลิตร)
//   farm/zones/+/moisture     → ความชื้นแยกรายโซน เช่น farm/zones/1/moisture
//   farm/zones/+/status       → สถานะวาล์วแยกรายโซน ("ON"/"OFF"/"AUTO")
//   farm/alerts               → การแจ้งเตือนจาก IoT Controller (JSON)
//
// PUBLISH (ส่งคำสั่งไปยังอุปกรณ์):
//   farm/zones/{id}/control   → เปิด/ปิดวาล์วโซนนั้น ("ON"/"OFF")
// ===================================================
const TOPICS = {
  moisture:    "farm/sensors/moisture",
  temperature: "farm/sensors/temperature",
  pressure:    "farm/sensors/pressure",
  flow:        "farm/sensors/flow",
  zoneMoisture: "farm/zones/+/moisture", // wildcard + = zone id
  zoneStatus:   "farm/zones/+/status",
  alerts:       "farm/alerts",
};

// ===================================================
// DATA: ค่าเริ่มต้นของโซน (Fallback ก่อน MQTT ส่งมา)
// ===================================================
const INITIAL_ZONES = [
  {
    id: 1,
    name: "แปลงผักหน้าบ้าน",
    icon: "ti-plant",
    iconColor: "#1D9E75",
    iconBg: "#e1f5ee",
    moisture: null, // null = รอค่าจาก MQTT
    lastWatered: "06:00",
    isOn: false,
    mode: "auto",
  },
  {
    id: 2,
    name: "สนามหญ้าหลังบ้าน",
    icon: "ti-trees",
    iconColor: "#378ADD",
    iconBg: "#e6f1fb",
    moisture: null,
    lastWatered: null,
    isOn: false,
    mode: "auto",
  },
  {
    id: 3,
    name: "แปลงดอกไม้ข้างรั้ว",
    icon: "ti-flower",
    iconColor: "#BA7517",
    iconBg: "#faeeda",
    moisture: null,
    lastWatered: null,
    isOn: false,
    mode: "auto",
  },
  {
    id: 4,
    name: "เรือนกระจกผลไม้",
    icon: "ti-seeding",
    iconColor: "#534AB7",
    iconBg: "#eeedfe",
    moisture: null,
    lastWatered: null,
    isOn: false,
    mode: "auto",
  },
];

// ===================================================
// DATA: ปริมาณน้ำย้อนหลัง 7 วัน (ค่า mock — ขยายเชื่อม DB ได้)
// ===================================================
const WATER_HISTORY = [
  { day: "จ", liters: 145 },
  { day: "อ", liters: 162 },
  { day: "พ", liters: 138 },
  { day: "พฤ", liters: 190 },
  { day: "ศ", liters: 175 },
  { day: "ส", liters: 155 },
  { day: "อา", liters: 128 },
];

// ===================================================
// DATA: ตารางรดน้ำประจำวัน (เก็บใน RTC Module บน Controller)
// ===================================================
const SCHEDULES = [
  { id: 1, time: "06:00", label: "เสร็จแล้ว",     detail: "แปลงผัก · 15 นาที · 32 ล.",     status: "done" },
  { id: 2, time: "15:00", label: "ถัดไป",          detail: "สนาม + แปลงดอก · 20 นาที",       status: "next" },
  { id: 3, time: "19:30", label: "รอดำเนินการ",    detail: "เรือนกระจก · 10 นาที · 18 ล.",   status: "pending" },
];

// ===================================================
// HELPER: คำนวณสีของ progress bar ตามระดับความชื้น
//   < 40%  → แดง (ต้องรดน้ำด่วน)
//   40-60% → ส้ม (ใกล้ถึงเกณฑ์)
//   > 60%  → เขียว (ปกติ)
// ===================================================
function getMoistureColor(pct) {
  if (pct === null) return "#d1d5db";
  if (pct < 40)  return "#E24B4A";
  if (pct < 60)  return "#EF9F27";
  return "#1D9E75";
}

// ===================================================
// HELPER: สร้าง alert อัตโนมัติจากค่าความชื้นโซน
// ถ้าโซนไหนความชื้น < 40% → สร้าง alert ประเภท warn
// ===================================================
function buildMoistureAlerts(zones) {
  return zones
    .filter((z) => z.moisture !== null && z.moisture < 40)
    .map((z) => ({
      id: `moisture-${z.id}`,
      type: "warn",
      icon: "ti-alert-triangle",
      text: `${z.name} ความชื้นต่ำ (${z.moisture}%) — ระบบกำลังจะรดน้ำอัตโนมัติ`,
    }));
}

// ===================================================
// COMPONENT: StatusDot — จุดกะพริบสถานะ IoT
// ===================================================
function StatusDot() {
  return <div className="dot" aria-hidden="true" />;
}

// ===================================================
// COMPONENT: MetricCard — การ์ดค่าเซนเซอร์แต่ละตัว
// ===================================================
function MetricCard({ icon, iconColor, label, value, unit, change, changeType, loading }) {
  return (
    <div className="metric-card">
      <div className="metric-label">
        <i className={`ti ${icon}`} style={{ color: iconColor }} aria-hidden="true" />
        {label}
      </div>
      <div className="metric-value">
        {/* แสดง skeleton loader ขณะรอข้อมูลจาก MQTT */}
        {loading ? <span className="skeleton">--</span> : value}
        <span className="metric-unit">{unit}</span>
      </div>
      {change && (
        <div className={`metric-change ${changeType}`}>{change}</div>
      )}
    </div>
  );
}

// ===================================================
// COMPONENT: ZoneItem — แถวข้อมูลแต่ละโซน
// Toggle เปิด/ปิด → publish MQTT ไปยัง farm/zones/{id}/control
// ===================================================
function ZoneItem({ zone, onToggle }) {
  const moisture = zone.moisture;
  const color    = getMoistureColor(moisture);

  const badgeInfo = {
    on:   { cls: "badge-on",   text: "กำลังทำงาน" },
    off:  { cls: "badge-off",  text: "หยุด" },
    auto: { cls: "badge-auto", text: "อัตโนมัติ" },
  }[zone.mode];

  return (
    <div className="zone-item">
      <div className="zone-icon" style={{ background: zone.iconBg }}>
        <i className={`ti ${zone.icon}`} style={{ color: zone.iconColor }} aria-hidden="true" />
      </div>

      <div className="zone-info">
        <div className="zone-name">{zone.name}</div>
        <div className="zone-sub">
          {/* แสดง "รอข้อมูล..." ขณะที่ยังไม่ได้รับค่าจาก MQTT */}
          ความชื้น {moisture !== null ? `${moisture}%` : "รอข้อมูล..."}
          {zone.lastWatered ? ` · รดน้ำล่าสุด ${zone.lastWatered}` : ""}
        </div>

        {/* Progress bar: ความกว้าง = ค่าความชื้น% ที่รับมาจาก MQTT topic farm/zones/{id}/moisture */}
        <div className="progress-bar">
          <div
            className="progress-fill"
            style={{
              width: moisture !== null ? `${moisture}%` : "0%",
              background: color,
              transition: "width 0.6s ease, background 0.4s ease",
            }}
          />
        </div>
      </div>

      <div className="zone-controls">
        <span className={`badge ${badgeInfo.cls}`}>{badgeInfo.text}</span>

        {/* Toggle: เมื่อกด → publish "ON"/"OFF" ไปที่ farm/zones/{id}/control */}
        <label className="toggle" aria-label={`เปิด/ปิด ${zone.name}`}>
          <input
            type="checkbox"
            checked={zone.isOn}
            onChange={(e) => onToggle(zone.id, e.target.checked)}
          />
          <span className="slider-t" />
        </label>
      </div>
    </div>
  );
}

// ===================================================
// COMPONENT: ScheduleItem — แถวตารางรดน้ำ
// ===================================================
function ScheduleItem({ sched, countdown }) {
  const iconMap = {
    done:    <i className="ti ti-circle-check" style={{ color: "#1D9E75", fontSize: 18 }} />,
    pending: <i className="ti ti-clock"        style={{ color: "#aaa",    fontSize: 18 }} />,
  };
  return (
    <div className={`sched-item ${sched.status === "next" ? "sched-item--next" : ""}`}>
      <div>
        <div className={`sched-time ${sched.status === "next" ? "sched-time--next" : ""}`}>
          {sched.time} — {sched.label}
        </div>
        <div className="sched-detail">{sched.detail}</div>
      </div>
      {sched.status === "next"
        ? <span className="sched-next">{countdown}</span>
        : iconMap[sched.status]}
    </div>
  );
}

// ===================================================
// COMPONENT: BarChart — กราฟแท่ง 7 วัน
// ===================================================
function BarChart({ data }) {
  const maxVal = Math.max(...data.map((d) => d.liters));
  return (
    <div>
      <div className="mini-chart">
        {data.map((d, i) => (
          <div
            key={d.day}
            className="bar"
            style={{
              height: `${Math.round((d.liters / maxVal) * 100)}%`,
              background: i === data.length - 1 ? "#1D9E75" : "#5DCAA5",
            }}
            title={`${d.liters} ลิตร`}
          />
        ))}
      </div>
      <div className="bar-labels">
        {data.map((d) => <div key={d.day} className="bar-label">{d.day}</div>)}
      </div>
    </div>
  );
}

// ===================================================
// COMPONENT: AlertItem — รายการแจ้งเตือน
// ===================================================
function AlertItem({ alert }) {
  const iconColorMap = { warn: "#BA7517", info: "#185FA5", ok: "#0F6E56" };
  return (
    <div className={`alert-item alert-${alert.type}`}>
      <i className={`ti ${alert.icon} alert-icon`} style={{ color: iconColorMap[alert.type] }} />
      <div className="alert-text">{alert.text}</div>
    </div>
  );
}

// ===================================================
// COMPONENT: WaterUsageRow — แถวปริมาณน้ำต่อโซน
// ===================================================
function WaterUsageRow({ item }) {
  return (
    <div className="water-row">
      <div className="water-label">{item.label}</div>
      <div className="water-prog">
        <div className="water-fill" style={{ width: `${item.percent}%`, background: item.color }} />
      </div>
      <div className="water-val">{item.liters} ล.</div>
    </div>
  );
}


// ===================================================
// COMPONENT: Dashboard (Main)
// ===================================================
export default function Dashboard() {
  // --- State: ข้อมูลที่รับจาก MQTT ---
  const [zones,       setZones]       = useState(INITIAL_ZONES);
  const [sensorData,  setSensorData]  = useState({
    moisture:    null, // ความชื้นดินเฉลี่ย (%) — topic: farm/sensors/moisture
    temperature: null, // อุณหภูมิ (°C)        — topic: farm/sensors/temperature
    pressure:    null, // แรงดันน้ำ (bar)       — topic: farm/sensors/pressure
    flow:        null, // น้ำรวมวันนี้ (ลิตร)  — topic: farm/sensors/flow
  });
  const [mqttAlerts,  setMqttAlerts]  = useState([]); // alert จาก topic farm/alerts
  const [mqttStatus,  setMqttStatus]  = useState("กำลังเชื่อมต่อ..."); // สถานะการเชื่อมต่อ HiveMQ
  const [lastUpdated, setLastUpdated] = useState(null); // timestamp ของ message ล่าสุด
  const [countdown,   setCountdown]   = useState("--:--");

  // useRef เก็บ MQTT client ไว้ใช้ใน handler อื่น (publish)
  const mqttClientRef = useRef(null);

  // ===================================================
  // EFFECT: เชื่อมต่อ HiveMQ Cloud ผ่าน WebSocket (WSS)
  // และ subscribe ทุก topic ที่ต้องการ
  // ===================================================
  useEffect(() => {
    const client = mqtt.connect(MQTT_CONFIG.brokerUrl, MQTT_CONFIG.options);
    mqttClientRef.current = client;

    // --- เมื่อเชื่อมต่อสำเร็จ ---
    client.on("connect", () => {
      setMqttStatus("เชื่อมต่อแล้ว");

      // Subscribe ทุก topic พร้อมกัน
      const topicsToSubscribe = Object.values(TOPICS);
      client.subscribe(topicsToSubscribe, { qos: 1 }, (err) => {
        if (err) console.error("Subscribe error:", err);
      });
    });

    // --- เมื่อได้รับ message จาก HiveMQ ---
    client.on("message", (topic, message) => {
      const payload = message.toString().trim();
      setLastUpdated(new Date()); // บันทึกเวลาที่ได้รับข้อมูลล่าสุด

      // [1] ความชื้นดินเฉลี่ย — topic: farm/sensors/moisture
      if (topic === TOPICS.moisture) {
        setSensorData((prev) => ({ ...prev, moisture: parseFloat(payload) }));
      }

      // [2] อุณหภูมิ — topic: farm/sensors/temperature
      else if (topic === TOPICS.temperature) {
        setSensorData((prev) => ({ ...prev, temperature: parseFloat(payload) }));
      }

      // [3] แรงดันน้ำในท่อ — topic: farm/sensors/pressure
      else if (topic === TOPICS.pressure) {
        setSensorData((prev) => ({ ...prev, pressure: parseFloat(payload) }));
      }

      // [4] ปริมาณน้ำสะสมวันนี้ — topic: farm/sensors/flow
      else if (topic === TOPICS.flow) {
        setSensorData((prev) => ({ ...prev, flow: parseFloat(payload) }));
      }

      // [5] ความชื้นแยกรายโซน — topic: farm/zones/{id}/moisture
      // ดึง zone id จาก topic เช่น "farm/zones/2/moisture" → id = 2
      else if (topic.match(/^farm\/zones\/(\d+)\/moisture$/)) {
        const zoneId = parseInt(topic.split("/")[2]);
        setZones((prev) =>
          prev.map((z) =>
            z.id === zoneId ? { ...z, moisture: parseFloat(payload) } : z
          )
        );
      }

      // [6] สถานะวาล์วแยกรายโซน — topic: farm/zones/{id}/status
      // payload คาดว่าเป็น "ON" | "OFF" | "AUTO"
      else if (topic.match(/^farm\/zones\/(\d+)\/status$/)) {
        const zoneId = parseInt(topic.split("/")[2]);
        const mode   = payload.toLowerCase(); // "on" | "off" | "auto"
        setZones((prev) =>
          prev.map((z) =>
            z.id === zoneId
              ? { ...z, mode, isOn: mode === "on" }
              : z
          )
        );
      }

      // [7] การแจ้งเตือนจาก IoT Controller — topic: farm/alerts
      // payload คาดว่าเป็น JSON เช่น { "type": "warn", "text": "..." }
      else if (topic === TOPICS.alerts) {
        try {
          const alertObj = JSON.parse(payload);
          setMqttAlerts((prev) => {
            // เพิ่มและตัดเหลือแค่ 5 รายการล่าสุด
            const updated = [{ ...alertObj, id: Date.now(), icon: "ti-alert-triangle" }, ...prev];
            return updated.slice(0, 5);
          });
        } catch {
          console.warn("farm/alerts: JSON parse error:", payload);
        }
      }
    });

    // --- เมื่อการเชื่อมต่อขาดหาย (กำลัง reconnect) ---
    client.on("reconnect", () => setMqttStatus("กำลัง reconnect..."));

    // --- เมื่อ offline ---
    client.on("offline",   () => setMqttStatus("ออฟไลน์"));

    // --- เมื่อเกิด error ---
    client.on("error", (err) => {
      setMqttStatus("เชื่อมต่อไม่ได้");
      console.error("MQTT Error:", err);
    });

    // Cleanup: ตัดการเชื่อมต่อเมื่อ component ถูก unmount
    return () => client.end();
  }, []);

  // ===================================================
  // EFFECT: Countdown Timer — นับถอยหลังสู่รอบรดน้ำถัดไป
  // ===================================================
  useEffect(() => {
    const tick = () => {
      const now    = new Date();
      const target = new Date();
      target.setHours(15, 0, 0, 0);
      const diff = Math.floor((target - now) / 1000);
      if (diff <= 0) { setCountdown("เสร็จแล้ว"); return; }
      const h = Math.floor(diff / 3600);
      const m = Math.floor((diff % 3600) / 60);
      const s = diff % 60;
      setCountdown((h > 0 ? h + ":" : "") + String(m).padStart(2,"0") + ":" + String(s).padStart(2,"0"));
    };
    tick();
    const id = setInterval(tick, 1000);
    return () => clearInterval(id);
  }, []);

  // ===================================================
  // HANDLER: handleToggleZone
  // เมื่อกด Toggle → publish คำสั่งไปที่ farm/zones/{id}/control
  // IoT Controller รับแล้วสั่ง Relay เปิด/ปิด Solenoid Valve
  // ===================================================
  const handleToggleZone = (zoneId, newState) => {
    const command = newState ? "ON" : "OFF";

    // อัปเดต UI ทันทีโดยไม่รอ confirmation จาก broker (optimistic update)
    setZones((prev) =>
      prev.map((z) =>
        z.id === zoneId
          ? { ...z, isOn: newState, mode: newState ? "on" : "off" }
          : z
      )
    );

    // Publish คำสั่งไปที่ HiveMQ → IoT Controller รับและสั่งวาล์ว
    if (mqttClientRef.current?.connected) {
      mqttClientRef.current.publish(
        `farm/zones/${zoneId}/control`, // topic สำหรับควบคุมโซนนั้น
        command,                         // payload: "ON" หรือ "OFF"
        { qos: 1, retain: false },       // QoS 1 = มั่นใจว่าส่งถึง
        (err) => { if (err) console.error("Publish error:", err); }
      );
    } else {
      console.warn("MQTT ไม่ได้เชื่อมต่อ — คำสั่งไม่ถูกส่ง");
    }
  };

  // รวม alert จาก MQTT + alert อัตโนมัติจากความชื้นต่ำ
  const allAlerts = [...buildMoistureAlerts(zones), ...mqttAlerts].slice(0, 5);

  // ปริมาณน้ำรวมวันนี้: ใช้ค่าจาก MQTT flow sensor ถ้ามี ไม่งั้นใช้ mock
  const totalWater = sensorData.flow ?? 128;

  // ป้ายสถานะ MQTT สำหรับ header
  const isConnected = mqttStatus === "เชื่อมต่อแล้ว";

  // เวลา last update
  const lastUpdatedText = lastUpdated
    ? lastUpdated.toLocaleTimeString("th-TH", { hour: "2-digit", minute: "2-digit" })
    : "--:--";

  // สรุปปริมาณน้ำต่อโซน (mock — ขยายเชื่อมกับ flow meter แต่ละโซนได้)
  const ZONE_WATER_USAGE = [
    { label: "แปลงผัก",    liters: 32, percent: 64, color: "#1D9E75" },
    { label: "สนามหญ้า",   liters: 20, percent: 40, color: "#378ADD" },
    { label: "แปลงดอก",   liters: 15, percent: 30, color: "#EF9F27" },
    { label: "เรือนกระจก", liters: 26, percent: 52, color: "#534AB7" },
  ];

  return (
    <div className="dash">

      {/* HEADER */}
      <header className="header">
        <div className="header-left">
          <div className="logo">
            <i className="ti ti-droplet" style={{ color: "white", fontSize: 20 }} />
          </div>
          <div className="title-block">
            <h1>Smart Watering</h1>
            {/* แสดงเวลา last MQTT message */}
            <p>ระบบรดน้ำอัตโนมัติ IoT · อัปเดตล่าสุด {lastUpdatedText}</p>
          </div>
        </div>

        {/* สถานะ HiveMQ: สีเปลี่ยนตามสถานะการเชื่อมต่อ */}
        <div className={`status-pill ${isConnected ? "" : "status-pill--error"}`}>
          <StatusDot />
          {mqttStatus} · 6 เซนเซอร์
        </div>
      </header>

      {/* METRIC CARDS: ค่าจาก MQTT sensor topics */}
      <section className="metrics" aria-label="ค่าเซนเซอร์">

        {/* ความชื้นดินเฉลี่ย — farm/sensors/moisture */}
        <MetricCard
          icon="ti-droplet-half-2"
          iconColor="#1D9E75"
          label="ความชื้นดิน"
          value={sensorData.moisture ?? "--"}
          unit="%"
          loading={sensorData.moisture === null}
          change={sensorData.moisture !== null
            ? (sensorData.moisture >= 60 ? "✓ อยู่ในเกณฑ์ดี" : "⚠ ต่ำกว่าเกณฑ์")
            : "รอข้อมูลจากเซนเซอร์"}
          changeType={sensorData.moisture !== null
            ? (sensorData.moisture >= 60 ? "good" : "warn")
            : ""}
        />

        {/* อุณหภูมิ — farm/sensors/temperature */}
        <MetricCard
          icon="ti-temperature"
          iconColor="#BA7517"
          label="อุณหภูมิ"
          value={sensorData.temperature ?? "--"}
          unit="°C"
          loading={sensorData.temperature === null}
          change={sensorData.temperature !== null
            ? (sensorData.temperature > 35 ? "↑ สูงกว่าปกติ" : "✓ ปกติ")
            : "รอข้อมูลจากเซนเซอร์"}
          changeType={sensorData.temperature !== null
            ? (sensorData.temperature > 35 ? "warn" : "good")
            : ""}
        />

        {/* แรงดันน้ำ — farm/sensors/pressure */}
        <MetricCard
          icon="ti-gauge"
          iconColor="#378ADD"
          label="แรงดันน้ำ"
          value={sensorData.pressure ?? "--"}
          unit=" bar"
          loading={sensorData.pressure === null}
          change={sensorData.pressure !== null
            ? (sensorData.pressure >= 1.5 ? "✓ ปกติ" : "⚠ แรงดันต่ำ")
            : "รอข้อมูลจากเซนเซอร์"}
          changeType={sensorData.pressure !== null
            ? (sensorData.pressure >= 1.5 ? "good" : "bad")
            : ""}
        />

        {/* ปริมาณน้ำวันนี้ — farm/sensors/flow */}
        <MetricCard
          icon="ti-droplets"
          iconColor="#378ADD"
          label="น้ำวันนี้"
          value={totalWater}
          unit=" ล."
          loading={sensorData.flow === null}
          change="จาก 200 ล. ที่วางแผน"
          changeType=""
        />
      </section>

      {/* MAIN GRID */}
      <div className="main-grid">

        {/* รายการโซนรดน้ำ */}
        <div className="zones-card">
          <div className="card-head">
            <div className="card-title">
              <i className="ti ti-map-2" style={{ color: "#1D9E75" }} />
              โซนรดน้ำ
            </div>
            <button className="add-btn">
              <i className="ti ti-plus" /> เพิ่มโซน
            </button>
          </div>
          <div className="zone-list">
            {zones.map((zone) => (
              <ZoneItem key={zone.id} zone={zone} onToggle={handleToggleZone} />
            ))}
          </div>
        </div>

        {/* Sidebar */}
        <div className="sidebar">

          {/* ตารางรดน้ำ */}
          <div className="sched-card">
            <div className="card-title">
              <i className="ti ti-clock" style={{ fontSize: 14, color: "#555" }} />
              ตารางรดน้ำวันนี้
            </div>
            <div className="sched-list">
              {SCHEDULES.map((sched) => (
                <ScheduleItem key={sched.id} sched={sched} countdown={countdown} />
              ))}
            </div>
          </div>

          {/* สภาพอากาศ */}
          <div className="weather-card">
            <div className="card-title">
              <i className="ti ti-cloud-sun" style={{ fontSize: 14, color: "#555" }} />
              สภาพอากาศ
            </div>
            <div className="weather-main">
              <div className="weather-icon">⛅</div>
              <div>
                <div className="weather-temp">
                  {sensorData.temperature !== null ? `${sensorData.temperature}°C` : "--°C"}
                </div>
                <div className="weather-info">ความชื้น 78% · ลม 12 กม./ชม.</div>
                <div className="weather-info weather-rain">ฝนคาดการณ์: พรุ่งนี้ 60%</div>
              </div>
            </div>
          </div>

        </div>
      </div>

      {/* BOTTOM GRID */}
      <div className="bottom-grid">

        {/* กราฟ 7 วัน */}
        <div className="chart-card">
          <div className="card-head">
            <div className="card-title">
              <i className="ti ti-chart-bar" style={{ color: "#555" }} />
              การใช้น้ำ 7 วัน
            </div>
            <span className="chart-unit">ลิตร</span>
          </div>
          <BarChart data={WATER_HISTORY} />
        </div>

        {/* แจ้งเตือน + ปริมาณน้ำต่อโซน */}
        <div className="chart-card">
          <div className="card-head">
            <div className="card-title">
              <i className="ti ti-bell" style={{ color: "#555" }} />
              การแจ้งเตือน
            </div>
            {allAlerts.filter((a) => a.type === "warn").length > 0 && (
              <span className="alert-count-badge">
                {allAlerts.filter((a) => a.type === "warn").length} ด่วน
              </span>
            )}
          </div>

          <div className="alert-list">
            {allAlerts.length === 0 ? (
              <div className="alert-item alert-ok">
                <i className="ti ti-circle-check alert-icon" style={{ color: "#0F6E56" }} />
                <div className="alert-text">ทุกอย่างปกติ ไม่มีการแจ้งเตือน</div>
              </div>
            ) : (
              allAlerts.map((alert) => <AlertItem key={alert.id} alert={alert} />)
            )}
          </div>

          <div className="water-section">
            <div className="card-title" style={{ fontSize: 13, marginBottom: 8 }}>
              <i className="ti ti-droplet" />
              การใช้น้ำวันนี้ต่อโซน
            </div>
            <div className="water-used">
              {ZONE_WATER_USAGE.map((item) => (
                <WaterUsageRow key={item.label} item={item} />
              ))}
            </div>
          </div>
        </div>

      </div>
    </div>
  );
}