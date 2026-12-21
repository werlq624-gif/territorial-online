/**
 * Territorial Arena Online - Yüksek Performanslı Sunucu Yetkili Oyun Sunucusu
 * - Render Web Service uyumlu (process.env.PORT || 3000)
 * - Yalnızca WebSocket (transports: ['websocket']), sıfır HTTP polling gecikmesi
 * - Native bağımlılık YOK (Saf JS Even-Odd Scanline ile 1200x650 Gerçek Dünya Haritası)
 * - O(1) sınır dizisi (borderSet) + tick başına piksel bütçesi ile sıfır event-loop kilidi
 * - Ham 32-bit binary piksel delta: packed = (pixelIndex << 10) | ownerId
 * - 3.5 Hz istatistik akışı + 0.0..1.0 canlı Bot Saldırganlığı sistemi
 */

'use strict';

const path = require('path');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');
const topojson = require('topojson-client');
const worldLandTopology = require('world-atlas/land-50m.json');

// =========================================================================
// 1. HARİTA SABİTLERİ VE ORTAK KIRPILMIŞ MERKATÖR PROJEKSİYONU
// =========================================================================
const PORT = process.env.PORT || 3000;

const W = 1200;
const H = 650;
const SIZE = W * H; // 780.000 hücre (< 2^20 -> 20 bit index + 10 bit ownerId = 30 bit)

const MIN_LAT = -56;
const MAX_LAT = 75;

function latToMercY(lat) {
    const clamped = Math.max(-85, Math.min(85, lat));
    const rad = (clamped * Math.PI) / 180;
    return Math.log(Math.tan(Math.PI / 4 + rad / 2));
}

const MERC_MAX = latToMercY(MAX_LAT);
const MERC_MIN = latToMercY(MIN_LAT);
const MERC_SPAN = MERC_MAX - MERC_MIN;

// GeoJSON/TopoJSON sırası her zaman [lon, lat] şeklindedir.
function project(lon, lat) {
    return {
        x: ((lon + 180) / 360) * W,
        y: ((MERC_MAX - latToMercY(lat)) / MERC_SPAN) * H
    };
}

// Deniz rota bulma için 3x3 kaba su ızgarası (400x217 -> dar boğazlar açık kalır)
const NAV_SCALE = 3;
const NAV_W = Math.ceil(W / NAV_SCALE);
const NAV_H = Math.ceil(H / NAV_SCALE);
const NAV_SIZE = NAV_W * NAV_H;

// Simülasyon hızı: 14 tick/sn (~71ms) + CPU kilidini önleyen tick başına piksel bütçesi
const TICK_RATE = 14;
const FIXED_DT = 1 / TICK_RATE;
const TICK_MS = Math.round(1000 / TICK_RATE);
const MAX_PIXELS_PER_TICK = 18000; // Tüm haritada tek tick'te CPU'yu kilitlemeyecek dengeli sınır
const STATS_EVERY_N_TICKS = 4;     // 14 / 4 = 3.5 Hz ülke asker & skor güncellemesi
const BOATS_EVERY_N_TICKS = 2;     // 7 Hz tekne konum güncellemesi

const INCOME_INTERVAL = 0.8;
const SPAWN_DURATION_SEC = 10;
const PUBLIC_LOBBY_AUTOSTART_SEC = 15;
const MAX_NATIONS_PER_ROOM = 240;

const ALLOWED_COLORS = [
    '#e11d48', '#2563eb', '#16a34a', '#d97706',
    '#7c3aed', '#0891b2', '#db2777', '#65a30d',
    '#ea580c', '#0284c7', '#059669', '#9333ea',
    '#ca8a04', '#dc2626', '#4f46e5', '#0d9488'
];

// Gerçek başkent/merkez enlem-boylamlarıyla 74 ülke
const REAL_COUNTRIES = [
    { name: 'Türkiye', lon: 32.85, lat: 39.93 },
    { name: 'Almanya', lon: 13.40, lat: 52.52 },
    { name: 'Fransa', lon: 2.35, lat: 48.85 },
    { name: 'İngiltere', lon: -0.12, lat: 51.50 },
    { name: 'İtalya', lon: 12.49, lat: 41.90 },
    { name: 'İspanya', lon: -3.70, lat: 40.41 },
    { name: 'Rusya', lon: 37.61, lat: 55.75 },
    { name: 'Ukrayna', lon: 30.52, lat: 50.45 },
    { name: 'ABD', lon: -77.03, lat: 38.90 },
    { name: 'Çin', lon: 116.40, lat: 39.90 },
    { name: 'Japonya', lon: 139.69, lat: 35.68 },
    { name: 'Hindistan', lon: 77.20, lat: 28.61 },
    { name: 'Brezilya', lon: -47.92, lat: -15.79 },
    { name: 'Mısır', lon: 31.23, lat: 30.04 },
    { name: 'Avustralya', lon: 149.13, lat: -35.28 },
    { name: 'Kanada', lon: -75.70, lat: 45.42 },
    { name: 'Meksika', lon: -99.13, lat: 19.43 },
    { name: 'Arjantin', lon: -58.38, lat: -34.60 },
    { name: 'Polonya', lon: 21.01, lat: 52.23 },
    { name: 'İsveç', lon: 18.06, lat: 59.33 },
    { name: 'Norveç', lon: 10.75, lat: 59.91 },
    { name: 'Yunanistan', lon: 23.73, lat: 37.98 },
    { name: 'İran', lon: 51.39, lat: 35.69 },
    { name: 'Suudi Arabistan', lon: 46.68, lat: 24.71 },
    { name: 'Güney Kore', lon: 126.98, lat: 37.57 },
    { name: 'Endonezya', lon: 106.85, lat: -6.21 },
    { name: 'Güney Afrika', lon: 28.23, lat: -25.75 },
    { name: 'Nijerya', lon: 7.49, lat: 9.06 },
    { name: 'Fas', lon: -6.84, lat: 34.02 },
    { name: 'Cezayir', lon: 3.06, lat: 36.75 },
    { name: 'Etiyopya', lon: 38.76, lat: 9.03 },
    { name: 'Kenya', lon: 36.82, lat: -1.29 },
    { name: 'Pakistan', lon: 73.05, lat: 33.69 },
    { name: 'Tayland', lon: 100.50, lat: 13.76 },
    { name: 'Vietnam', lon: 105.85, lat: 21.03 },
    { name: 'Kazakistan', lon: 71.45, lat: 51.16 },
    { name: 'Peru', lon: -77.04, lat: -12.05 },
    { name: 'Şili', lon: -70.67, lat: -33.45 },
    { name: 'Kolombiya', lon: -74.07, lat: 4.71 },
    { name: 'Venezuela', lon: -66.90, lat: 10.48 },
    { name: 'Yeni Zelanda', lon: 174.78, lat: -41.29 },
    { name: 'Finlandiya', lon: 24.94, lat: 60.17 },
    { name: 'Romanya', lon: 26.10, lat: 44.43 },
    { name: 'Irak', lon: 44.37, lat: 33.31 },
    { name: 'Filipinler', lon: 120.98, lat: 14.60 },
    { name: 'Portekiz', lon: -8.60, lat: 39.50 },
    { name: 'Macaristan', lon: 19.04, lat: 47.50 },
    { name: 'Avusturya', lon: 16.37, lat: 48.21 },
    { name: 'İrlanda', lon: -7.50, lat: 53.35 },
    { name: 'İzlanda', lon: -19.00, lat: 64.96 },
    { name: 'Belarus', lon: 27.57, lat: 53.90 },
    { name: 'Libya', lon: 13.19, lat: 32.89 },
    { name: 'Sudan', lon: 32.56, lat: 15.50 },
    { name: 'Kongo', lon: 15.31, lat: -4.32 },
    { name: 'Tanzanya', lon: 35.75, lat: -6.16 },
    { name: 'Mali', lon: -8.00, lat: 12.64 },
    { name: 'Angola', lon: 13.23, lat: -8.84 },
    { name: 'Madagaskar', lon: 47.51, lat: -18.88 },
    { name: 'Somali', lon: 45.32, lat: 2.05 },
    { name: 'Namibya', lon: 17.08, lat: -22.56 },
    { name: 'Özbekistan', lon: 69.24, lat: 41.30 },
    { name: 'Moğolistan', lon: 106.92, lat: 47.92 },
    { name: 'Afganistan', lon: 69.17, lat: 34.53 },
    { name: 'Myanmar', lon: 96.17, lat: 19.76 },
    { name: 'Malezya', lon: 101.69, lat: 3.14 },
    { name: 'Yemen', lon: 44.21, lat: 15.37 },
    { name: 'Umman', lon: 58.38, lat: 23.59 },
    { name: 'Azerbaycan', lon: 49.87, lat: 40.41 },
    { name: 'Bangladeş', lon: 90.41, lat: 23.81 },
    { name: 'Küba', lon: -82.37, lat: 23.11 },
    { name: 'Guatemala', lon: -90.51, lat: 14.63 },
    { name: 'Bolivya', lon: -68.15, lat: -16.50 },
    { name: 'Ekvador', lon: -78.47, lat: -0.18 },
    { name: 'Papua Yeni Gine', lon: 147.18, lat: -9.44 }
];

function hslToHex(h, s, l) {
    s /= 100;
    l /= 100;
    const k = n => (n + h / 30) % 12;
    const a = s * Math.min(l, 1 - l);
    const f = n => l - a * Math.max(-1, Math.min(k(n) - 3, Math.min(9 - k(n), 1)));
    const toHex = x => Math.round(x * 255).toString(16).padStart(2, '0');
    return `#${toHex(f(0))}${toHex(f(8))}${toHex(f(4))}`;
}

function sanitizeName(raw) {
    const clean = String(raw || '').replace(/[^\p{L}\p{N}\s._-]/gu, '').trim().slice(0, 15);
    return clean || 'Komutan';
}

function sanitizeColor(raw) {
    if (typeof raw === 'string' && /^#[0-9a-fA-F]{6}$/.test(raw)) return raw;
    return ALLOWED_COLORS[0];
}

function clampAggression(val) {
    const num = Number(val);
    if (!Number.isFinite(num)) return 0.5;
    // 0..100 yüzde veya 0.0..1.0 aralığını güvenle 0.0..1.0'a çevir
    const normalized = num > 1 ? num / 100 : num;
    return Math.round(Math.max(0, Math.min(1, normalized)) * 100) / 100;
}

function getAggressionLabel(agg) {
    const pct = Math.round(agg * 100);
    if (pct === 0) return 'Pasif';
    if (pct <= 40) return 'Sakin';
    if (pct <= 75) return 'Dengeli';
    if (pct <= 90) return 'Agresif';
    return 'Kaos';
}

// =========================================================================
// 2. SAF JAVASCRIPT (PURE JS) SCANLINE POLİGON RASTERİZATÖRÜ
// =========================================================================
function rasterizePolygonRings(terrain, rings) {
    if (!rings || rings.length === 0) return;

    const outer = rings[0];
    let maxLat = -90;
    for (let i = 0; i < outer.length; i++) {
        if (outer[i][1] > maxLat) maxLat = outer[i][1];
    }
    if (maxLat < -59) return;

    const projectedRings = [];
    let globalMinX = Infinity;
    let globalMaxX = -Infinity;
    let globalMinY = Infinity;
    let globalMaxY = -Infinity;

    for (let r = 0; r < rings.length; r++) {
        const ring = rings[r];
        if (!ring || ring.length < 3) continue;
        const pts = new Float32Array(ring.length * 2);
        let prevLon = ring[0][0];
        let unwrappedLon = prevLon;

        for (let i = 0; i < ring.length; i++) {
            const lon = ring[i][0];
            const lat = ring[i][1];
            if (i > 0) {
                let dLon = lon - prevLon;
                if (dLon > 180) dLon -= 360;
                else if (dLon < -180) dLon += 360;
                unwrappedLon += dLon;
                prevLon = lon;
            }
            const p = project(unwrappedLon, lat);
            pts[i * 2] = p.x;
            pts[i * 2 + 1] = p.y;
            if (r === 0) {
                if (p.x < globalMinX) globalMinX = p.x;
                if (p.x > globalMaxX) globalMaxX = p.x;
                if (p.y < globalMinY) globalMinY = p.y;
                if (p.y > globalMaxY) globalMaxY = p.y;
            }
        }
        projectedRings.push(pts);
    }

    if (projectedRings.length === 0 || globalMaxY < 0 || globalMinY >= H) return;

    const minY = Math.max(0, Math.floor(globalMinY));
    const maxY = Math.min(H - 1, Math.ceil(globalMaxY));

    const offsets = [0];
    if (globalMinX < 0) offsets.push(W);
    if (globalMaxX > W) offsets.push(-W);

    const xs = [];

    for (let o = 0; o < offsets.length; o++) {
        const ox = offsets[o];
        const edges = [];

        for (let r = 0; r < projectedRings.length; r++) {
            const pts = projectedRings[r];
            const count = pts.length / 2;
            const isClosed =
                Math.abs(pts[0] - pts[(count - 1) * 2]) < 1e-4 &&
                Math.abs(pts[1] - pts[(count - 1) * 2 + 1]) < 1e-4;
            const segCount = isClosed ? count - 1 : count;

            for (let i = 0; i < segCount; i++) {
                const j = (i + 1) % count;
                const x1 = pts[i * 2] + ox;
                const y1 = pts[i * 2 + 1];
                const x2 = pts[j * 2] + ox;
                const y2 = pts[j * 2 + 1];
                if (y1 === y2) continue;
                edges.push(x1, y1, x2, y2);
            }
        }

        const edgeCount = edges.length / 4;
        if (edgeCount === 0) continue;

        for (let y = minY; y <= maxY; y++) {
            const sy = y + 0.5;
            xs.length = 0;

            for (let e = 0; e < edgeCount; e++) {
                const b = e * 4;
                const y1 = edges[b + 1];
                const y2 = edges[b + 3];
                if ((y1 <= sy && y2 > sy) || (y2 <= sy && y1 > sy)) {
                    const x1 = edges[b];
                    const x2 = edges[b + 2];
                    xs.push(x1 + ((sy - y1) / (y2 - y1)) * (x2 - x1));
                }
            }

            if (xs.length < 2) continue;
            xs.sort((a, b) => a - b);

            const row = y * W;
            for (let k = 0; k + 1 < xs.length; k += 2) {
                const x0 = Math.max(0, Math.ceil(xs[k] - 0.5));
                const x1 = Math.min(W - 1, Math.floor(xs[k + 1] - 0.5));
                for (let x = x0; x <= x1; x++) {
                    terrain[row + x] = 1;
                }
            }
        }
    }
}

function rasterizeGeoJSON(terrain, geo) {
    if (!geo) return;
    switch (geo.type) {
        case 'FeatureCollection':
            for (let i = 0; i < geo.features.length; i++) rasterizeGeoJSON(terrain, geo.features[i]);
            break;
        case 'Feature':
            rasterizeGeoJSON(terrain, geo.geometry);
            break;
        case 'GeometryCollection':
            for (let i = 0; i < geo.geometries.length; i++) rasterizeGeoJSON(terrain, geo.geometries[i]);
            break;
        case 'Polygon':
            rasterizePolygonRings(terrain, geo.coordinates);
            break;
        case 'MultiPolygon':
            for (let i = 0; i < geo.coordinates.length; i++) rasterizePolygonRings(terrain, geo.coordinates[i]);
            break;
    }
}

function carveWaterSegment(terrain, x0, y0, x1, y1, radius) {
    const dist = Math.hypot(x1 - x0, y1 - y0);
    const steps = Math.max(2, Math.ceil(dist * 2));
    const rCeil = Math.ceil(radius);
    const r2 = radius * radius;

    for (let s = 0; s <= steps; s++) {
        const t = s / steps;
        const cx = x0 + (x1 - x0) * t;
        const cy = y0 + (y1 - y0) * t;
        const ix = Math.round(cx);
        const iy = Math.round(cy);

        for (let dy = -rCeil; dy <= rCeil; dy++) {
            const ny = iy + dy;
            if (ny < 0 || ny >= H) continue;
            const row = ny * W;
            for (let dx = -rCeil; dx <= rCeil; dx++) {
                const nx = ix + dx;
                if (nx < 0 || nx >= W) continue;
                const ddx = nx - cx;
                const ddy = ny - cy;
                if (ddx * ddx + ddy * ddy <= r2) terrain[row + nx] = 0;
            }
        }
    }
}

function ensureStrategicStraitsPureJS(terrain) {
    const straits = [
        { radius: 1.35, pts: [[29.15, 41.27], [29.07, 41.10], [28.99, 40.96]] },
        { radius: 1.35, pts: [[26.75, 40.44], [26.42, 40.16], [26.14, 39.96]] },
        { radius: 1.50, pts: [[-5.85, 35.94], [-5.55, 35.97], [-5.20, 36.02]] },
        { radius: 1.30, pts: [[32.30, 31.32], [32.35, 30.60], [32.56, 29.88]] },
        { radius: 1.30, pts: [[-79.94, 9.42], [-79.72, 9.15], [-79.52, 8.88]] },
        { radius: 1.40, pts: [[10.80, 56.10], [11.05, 55.35], [11.20, 54.65]] },
        { radius: 1.50, pts: [[56.05, 26.52], [56.45, 26.58], [56.85, 26.25]] },
        { radius: 1.50, pts: [[43.18, 12.82], [43.35, 12.56], [43.65, 12.25]] },
        { radius: 1.50, pts: [[103.50, 1.32], [104.05, 1.15], [104.55, 1.30]] }
    ];

    for (let i = 0; i < straits.length; i++) {
        const st = straits[i];
        for (let k = 0; k < st.pts.length - 1; k++) {
            const p0 = project(st.pts[k][0], st.pts[k][1]);
            const p1 = project(st.pts[k + 1][0], st.pts[k + 1][1]);
            carveWaterSegment(terrain, p0.x, p0.y, p1.x, p1.y, st.radius);
        }
    }
}

// =========================================================================
// 3. RLE SIKIŞTIRMA (İLK BAĞLANTI İÇİN ULTRA KÜÇÜK İKİLİ PAKET)
// =========================================================================
function encodeRLEBuffer(uint8Arr) {
    const runs = [];
    const len = uint8Arr.length;
    if (len === 0) return Buffer.alloc(0);

    let curVal = uint8Arr[0];
    let count = 1;

    for (let i = 1; i < len; i++) {
        const v = uint8Arr[i];
        if (v === curVal && count < 0xFFFFFF) {
            count++;
        } else {
            runs.push(((count << 8) | curVal) >>> 0);
            curVal = v;
            count = 1;
        }
    }
    runs.push(((count << 8) | curVal) >>> 0);

    const out = new Uint32Array(runs);
    return Buffer.from(out.buffer, out.byteOffset, out.byteLength);
}

// =========================================================================
// 4. SUNUCU AÇILIŞINDA TEK SEFERLİK HARİTA & DENİZ IZGARASI HAZIRLIĞI
// =========================================================================
console.log('[Harita] world-atlas/land-50m.json saf JS scanline motoruyla işleniyor...');
const t0 = Date.now();

const WORLD_TERRAIN = new Uint8Array(SIZE);
const landGeo = topojson.feature(worldLandTopology, worldLandTopology.objects.land);
rasterizeGeoJSON(WORLD_TERRAIN, landGeo);
ensureStrategicStraitsPureJS(WORLD_TERRAIN);

let TOTAL_WORLD_LAND = 0;
for (let i = 0; i < SIZE; i++) TOTAL_WORLD_LAND += WORLD_TERRAIN[i];

const WORLD_TERRAIN_RLE = encodeRLEBuffer(WORLD_TERRAIN);

const WORLD_NAV_WATER = new Uint8Array(NAV_SIZE);
const WORLD_NAV_PX = new Int32Array(NAV_SIZE);
WORLD_NAV_PX.fill(-1);

for (let gy = 0; gy < NAV_H; gy++) {
    const y0 = gy * NAV_SCALE;
    const y1 = Math.min(H, y0 + NAV_SCALE);
    const cy = (y0 + y1 - 1) * 0.5;
    for (let gx = 0; gx < NAV_W; gx++) {
        const x0 = gx * NAV_SCALE;
        const x1 = Math.min(W, x0 + NAV_SCALE);
        const cx = (x0 + x1 - 1) * 0.5;
        let bestPx = -1;
        let bestDist = 999;

        for (let py = y0; py < y1; py++) {
            const row = py * W;
            for (let px = x0; px < x1; px++) {
                const idx = row + px;
                if (WORLD_TERRAIN[idx] === 0) {
                    const d = Math.abs(px - cx) + Math.abs(py - cy);
                    if (d < bestDist) {
                        bestDist = d;
                        bestPx = idx;
                    }
                }
            }
        }
        if (bestPx >= 0) {
            const ni = gy * NAV_W + gx;
            WORLD_NAV_WATER[ni] = 1;
            WORLD_NAV_PX[ni] = bestPx;
        }
    }
}

console.log(
    `[Harita] Hazır! ${W}x${H} | Kara: ${TOTAL_WORLD_LAND} px | RLE: ${(WORLD_TERRAIN_RLE.length / 1024).toFixed(1)} KB | Süre: ${Date.now() - t0}ms`
);

// Odalar arası paylaşılan sıfır-GC çalışma tamponları
const SHARED_WAVE_STAMP = new Int32Array(SIZE);
let sharedWaveStampSeq = 1;
const SHARED_RING = new Int32Array(45000);

const SHARED_DEDUP_STAMP = new Int32Array(SIZE);
let sharedDedupSeq = 1;

const SHARED_NAV_QUEUE = new Int32Array(NAV_SIZE);
const SHARED_NAV_PARENT = new Int32Array(NAV_SIZE);
const SHARED_NAV_VISITED = new Int32Array(NAV_SIZE);
let sharedNavStampSeq = 1;

// =========================================================================
// 5. SUNUCU YETKİLİ ODA VE OYUN SİMÜLASYONU SINIFI (GameRoom)
// =========================================================================
class GameRoom {
    constructor(code, isPublic, io) {
        this.code = code;
        this.isPublic = isPublic;
        this.io = io;

        this.phase = 'lobby'; // 'lobby' | 'spawn' | 'play' | 'ended'
        this.hostSocketId = null;

        // Oda ayarları (Bot saldırganlığı lobide ve maç içinde canlı değişebilir)
        this.settings = {
            botCount: 60,
            botAggression: 0.50 // 0.0 (Pasif) .. 1.0 (Kaos)
        };

        // Lobi oyuncuları: Map<socketId, { socketId, name, color, nationId }>
        this.players = new Map();

        // Oda harita bellek tamponları (asla tüm harita taraması yapılmaz)
        this.owner = new Uint8Array(SIZE);
        this.borderPos = new Int32Array(SIZE);
        this.borderPos.fill(-1);

        // Sadece bu tick'te değişen piksel indeksleri
        this.pendingDirty = [];
        this.nations = [null]; // 1-indexed
        this.waves = [];
        this.boats = [];
        this.nextBoatId = 1;
        this.hadBoatsLastEmit = false;

        this.tickCounter = 0;
        this.lobbyTimer = 0;
        this.spawnTimer = 0;
        this.incomeTimer = 0;
        this.lastBroadcastSec = -1;
        this.emptySince = null;
        this.winnerInfo = null;
    }

    getHumanCount() {
        return this.players.size;
    }

    addPlayer(socket, name, color) {
        this.emptySince = null;
        const player = {
            socketId: socket.id,
            name: sanitizeName(name),
            color: sanitizeColor(color),
            nationId: 0
        };
        this.players.set(socket.id, player);
        if (!this.hostSocketId) this.hostSocketId = socket.id;

        socket.join(this.code);

        if (this.phase === 'spawn' && this.nations.length < MAX_NATIONS_PER_ROOM) {
            const nid = this.createNation(player.name, player.color, false, socket.id);
            player.nationId = nid;
            this.broadcastNationsMeta();
        }

        if (this.isPublic && this.phase === 'lobby' && this.players.size >= 2 && this.lobbyTimer <= 0) {
            this.lobbyTimer = PUBLIC_LOBBY_AUTOSTART_SEC;
        }

        this.sendFullSyncTo(socket);
        this.broadcastLobbyState();
    }

    removePlayer(socketId) {
        const player = this.players.get(socketId);
        if (!player) return;

        this.players.delete(socketId);

        // Bağlantısı kopan oyuncunun ülkesini bot devralır
        if ((this.phase === 'play' || this.phase === 'spawn') && player.nationId > 0) {
            const nat = this.nations[player.nationId];
            if (nat && nat.alive) {
                nat.isBot = true;
                nat.socketId = null;
                nat.aiCd = 0.6;
                this.broadcastNationsMeta();
                this.io.to(this.code).emit('room_notice', `${nat.name} bağlantıyı kaybetti; ülkeyi Bot devraldı.`);
            }
        }

        if (this.hostSocketId === socketId) {
            const next = this.players.keys().next();
            this.hostSocketId = next.done ? null : next.value;
            if (this.hostSocketId) {
                this.io.to(this.code).emit('host_changed', this.hostSocketId);
            }
        }

        if (this.players.size === 0) {
            this.emptySince = Date.now();
        } else {
            this.broadcastLobbyState();
        }
    }

    setBotCount(socketId, count) {
        if (socketId !== this.hostSocketId || this.phase !== 'lobby') return;
        const allowed = [35, 60, 74];
        const parsed = Number(count);
        if (allowed.includes(parsed)) {
            this.settings.botCount = parsed;
            this.broadcastLobbyState();
            this.broadcastSettings();
        }
    }

    // Lobide ve maç içinde canlı olarak Bot Saldırganlığını güncelle (0.0 .. 1.0)
    setBotAggression(socketId, value) {
        if (socketId !== this.hostSocketId) return;
        const agg = clampAggression(value);
        if (this.settings.botAggression === agg) return;
        this.settings.botAggression = agg;

        // Mevcut botların bekleme süresini yeni saldırganlığa anında uyarla
        if (this.phase === 'play') {
            for (let i = 1; i < this.nations.length; i++) {
                const n = this.nations[i];
                if (n && n.alive && n.isBot) {
                    n.aiCd = Math.min(n.aiCd, this.computeBotCooldown(agg));
                }
            }
        }

        this.broadcastSettings();
        if (this.phase === 'lobby') {
            this.broadcastLobbyState();
        } else if (this.phase === 'play') {
            const pct = Math.round(agg * 100);
            this.io.to(this.code).emit('room_notice', `Bot Saldırganlığı güncellendi: %${pct} (${getAggressionLabel(agg)})`);
        }
    }

    broadcastSettings() {
        this.io.to(this.code).emit('settings_update', {
            botCount: this.settings.botCount,
            botAggression: this.settings.botAggression
        });
    }

    // ---------------------------------------------------------------------
    // AŞAMA GEÇİŞLERİ (LOBBY -> SPAWN 10sn -> PLAY -> LOBBY)
    // ---------------------------------------------------------------------
    startSpawnPhase(requesterSocketId) {
        if (this.phase !== 'lobby') return;
        if (requesterSocketId && requesterSocketId !== this.hostSocketId) return;
        if (this.players.size === 0) return;

        this.phase = 'spawn';
        this.spawnTimer = SPAWN_DURATION_SEC;
        this.lobbyTimer = 0;
        this.incomeTimer = 0;
        this.tickCounter = 0;
        this.winnerInfo = null;

        this.owner.fill(0);
        this.borderPos.fill(-1);
        this.pendingDirty.length = 0;
        this.nations = [null];
        this.waves = [];
        this.boats = [];
        this.hadBoatsLastEmit = false;

        for (const p of this.players.values()) {
            const nid = this.createNation(p.name, p.color, false, p.socketId);
            p.nationId = nid;
        }

        this.io.to(this.code).emit('phase_change', {
            phase: 'spawn',
            timer: Math.ceil(this.spawnTimer),
            ownerRle: encodeRLEBuffer(this.owner),
            nationsMeta: this.serializeNationsMeta(),
            settings: this.settings
        });
        this.broadcastLobbyState();
    }

    skipSpawnPhase(requesterSocketId) {
        if (this.phase !== 'spawn') return;
        if (requesterSocketId !== this.hostSocketId) return;
        this.beginMatch();
    }

    beginMatch() {
        if (this.phase !== 'spawn') return;

        const humanCoords = [];
        for (const p of this.players.values()) {
            const nat = this.nations[p.nationId];
            if (!nat) continue;
            if (!nat.placed) {
                const pt = this.findRandomEmptyLand(humanCoords);
                if (pt) {
                    this.claimCircle(nat.id, pt.x, pt.y, 4, false);
                    nat.spawnPt = pt;
                }
            }
            if (nat.spawnPt) humanCoords.push(nat.spawnPt);
        }

        const usedNames = new Set();
        for (const p of this.players.values()) usedNames.add(p.name.toLowerCase());

        let botsSpawned = 0;
        let colorIdx = 0;

        for (let i = 0; i < REAL_COUNTRIES.length && botsSpawned < this.settings.botCount; i++) {
            if (this.nations.length >= MAX_NATIONS_PER_ROOM) break;
            const c = REAL_COUNTRIES[i];
            if (usedNames.has(c.name.toLowerCase())) continue;

            const proj = project(c.lon, c.lat);
            const landPt = this.findNearestLandSpiral(proj.x, proj.y, 12);
            if (!landPt) continue;

            let tooClose = false;
            for (let h = 0; h < humanCoords.length; h++) {
                if (Math.hypot(landPt.x - humanCoords[h].x, landPt.y - humanCoords[h].y) < 16) {
                    tooClose = true;
                    break;
                }
            }
            if (tooClose) continue;

            const hue = (colorIdx * 137.508 + 22) % 360;
            const sat = 58 + (colorIdx % 3) * 10;
            const lit = 42 + (colorIdx % 2) * 8;
            const col = hslToHex(hue, sat, lit);
            colorIdx++;

            const bid = this.createNation(c.name, col, true, null);
            const claimed = this.claimCircle(bid, landPt.x, landPt.y, 4, false);
            if (claimed > 0) {
                botsSpawned++;
            } else {
                this.nations[bid].alive = false;
            }
        }

        this.phase = 'play';
        this.pendingDirty.length = 0;

        this.io.to(this.code).emit('phase_change', {
            phase: 'play',
            ownerRle: encodeRLEBuffer(this.owner),
            nationsMeta: this.serializeNationsMeta(),
            settings: this.settings
        });
        this.emitStatsSnapshot(true);
    }

    returnToLobby(requesterSocketId) {
        if (requesterSocketId && requesterSocketId !== this.hostSocketId) return;
        this.phase = 'lobby';
        this.lobbyTimer = 0;
        this.spawnTimer = 0;
        this.winnerInfo = null;
        this.owner.fill(0);
        this.borderPos.fill(-1);
        this.pendingDirty.length = 0;
        this.nations = [null];
        this.waves = [];
        this.boats = [];
        this.hadBoatsLastEmit = false;
        for (const p of this.players.values()) p.nationId = 0;

        this.io.to(this.code).emit('phase_change', {
            phase: 'lobby',
            ownerRle: encodeRLEBuffer(this.owner),
            nationsMeta: [],
            settings: this.settings
        });
        this.broadcastLobbyState();
    }

    // ---------------------------------------------------------------------
    // ÜLKE VE O(1) AKTİF SINIR LİSTESİ (borderSet) YÖNETİMİ
    // ---------------------------------------------------------------------
    createNation(name, color, isBot, socketId) {
        const id = this.nations.length;
        this.nations.push({
            id,
            name,
            color,
            isBot,
            socketId,
            troops: 850,
            lastGain: 0,
            tiles: 0,
            alive: true,
            placed: false,
            spawnPt: null,
            sumX: 0,
            sumY: 0,
            cx: 0,
            cy: 0,
            labelX: 0,
            labelY: 0,
            // O(1) aktif dış sınır pikselleri dizisi
            borders: new Int32Array(256),
            borderLen: 0,
            aiCd: 0.35 + Math.random() * 0.9
        });
        return id;
    }

    addBorderPixel(nid, idx) {
        if (this.borderPos[idx] !== -1) return;
        const nat = this.nations[nid];
        if (!nat) return;
        if (nat.borderLen >= nat.borders.length) {
            const next = new Int32Array(nat.borders.length * 2);
            next.set(nat.borders);
            nat.borders = next;
        }
        const pos = nat.borderLen++;
        nat.borders[pos] = idx;
        this.borderPos[idx] = pos;
    }

    removeBorderPixel(nid, idx) {
        const pos = this.borderPos[idx];
        if (pos === -1) return;
        const nat = this.nations[nid];
        if (!nat || nat.borderLen === 0) {
            this.borderPos[idx] = -1;
            return;
        }
        const lastIdx = nat.borders[--nat.borderLen];
        if (pos < nat.borderLen) {
            nat.borders[pos] = lastIdx;
            this.borderPos[lastIdx] = pos;
        }
        this.borderPos[idx] = -1;
    }

    refreshBorderStatus(idx) {
        const nid = this.owner[idx];
        if (nid === 0) return;
        const x = idx % W;
        const y = (idx / W) | 0;
        const isBorder =
            (x > 0 && this.owner[idx - 1] !== nid) ||
            (x < W - 1 && this.owner[idx + 1] !== nid) ||
            (y > 0 && this.owner[idx - W] !== nid) ||
            (y < H - 1 && this.owner[idx + W] !== nid);
        if (isBorder) this.addBorderPixel(nid, idx);
        else this.removeBorderPixel(nid, idx);
    }

    setCellOwner(idx, newOwner) {
        const oldOwner = this.owner[idx];
        if (oldOwner === newOwner) return;

        const x = idx % W;
        const y = (idx / W) | 0;

        if (oldOwner > 0) {
            this.removeBorderPixel(oldOwner, idx);
            const oldNat = this.nations[oldOwner];
            if (oldNat) {
                oldNat.tiles = Math.max(0, oldNat.tiles - 1);
                oldNat.sumX -= x;
                oldNat.sumY -= y;
                if (oldNat.tiles > 0) {
                    oldNat.cx = oldNat.sumX / oldNat.tiles;
                    oldNat.cy = oldNat.sumY / oldNat.tiles;
                }
            }
        }

        this.owner[idx] = newOwner;
        this.pendingDirty.push(idx);

        if (newOwner > 0) {
            const newNat = this.nations[newOwner];
            if (newNat) {
                newNat.tiles++;
                newNat.sumX += x;
                newNat.sumY += y;
                newNat.cx = newNat.sumX / newNat.tiles;
                newNat.cy = newNat.sumY / newNat.tiles;
            }
        }

        // Yalnızca bu piksel ve 4 komşusunun sınır durumunu O(1) güncelle
        this.refreshBorderStatus(idx);
        if (x > 0) this.refreshBorderStatus(idx - 1);
        if (x < W - 1) this.refreshBorderStatus(idx + 1);
        if (y > 0) this.refreshBorderStatus(idx - W);
        if (y < H - 1) this.refreshBorderStatus(idx + W);
    }

    claimCircle(nid, cx, cy, radius, allowOverride = false) {
        const nat = this.nations[nid];
        if (!nat) return 0;
        let claimed = 0;
        const r2 = radius * radius;
        for (let dy = -radius; dy <= radius; dy++) {
            const ny = cy + dy;
            if (ny < 1 || ny >= H - 1) continue;
            const row = ny * W;
            for (let dx = -radius; dx <= radius; dx++) {
                if (dx * dx + dy * dy > r2) continue;
                const nx = cx + dx;
                if (nx < 1 || nx >= W - 1) continue;
                const idx = row + nx;
                if (WORLD_TERRAIN[idx] !== 1) continue;
                if (!allowOverride && this.owner[idx] !== 0) continue;
                this.setCellOwner(idx, nid);
                claimed++;
            }
        }
        if (claimed > 0) {
            nat.placed = true;
            nat.labelX = nat.cx;
            nat.labelY = nat.cy;
        }
        return claimed;
    }

    refreshLabelAnchor(nat) {
        if (!nat || !nat.alive || nat.tiles === 0) return;
        const lx = Math.max(0, Math.min(W - 1, Math.round(nat.cx)));
        const ly = Math.max(0, Math.min(H - 1, Math.round(nat.cy)));
        if (this.owner[ly * W + lx] === nat.id) {
            nat.labelX = nat.cx;
            nat.labelY = nat.cy;
            return;
        }
        if (nat.borderLen > 0) {
            let bestX = lx;
            let bestY = ly;
            let bestD = Infinity;
            const step = Math.max(1, (nat.borderLen / 24) | 0);
            for (let i = 0; i < nat.borderLen; i += step) {
                const idx = nat.borders[i];
                const bx = idx % W;
                const by = (idx / W) | 0;
                const d = (bx - nat.cx) * (bx - nat.cx) + (by - nat.cy) * (by - nat.cy);
                if (d < bestD) {
                    bestD = d;
                    bestX = bx;
                    bestY = by;
                }
            }
            nat.labelX = bestX;
            nat.labelY = bestY;
        }
    }

    findNearestLandSpiral(cx, cy, maxR = 12) {
        const sx = Math.max(2, Math.min(W - 3, Math.round(cx)));
        const sy = Math.max(2, Math.min(H - 3, Math.round(cy)));
        if (WORLD_TERRAIN[sy * W + sx] === 1 && this.owner[sy * W + sx] === 0) {
            return { x: sx, y: sy };
        }
        for (let r = 1; r <= maxR; r++) {
            let bestX = -1;
            let bestY = -1;
            let bestD2 = Infinity;
            for (let dy = -r; dy <= r; dy++) {
                const ny = sy + dy;
                if (ny < 2 || ny >= H - 2) continue;
                const row = ny * W;
                for (let dx = -r; dx <= r; dx++) {
                    if (Math.abs(dx) !== r && Math.abs(dy) !== r) continue;
                    const nx = sx + dx;
                    if (nx < 2 || nx >= W - 2) continue;
                    const idx = row + nx;
                    if (WORLD_TERRAIN[idx] === 1 && this.owner[idx] === 0) {
                        const d2 = dx * dx + dy * dy;
                        if (d2 < bestD2) {
                            bestD2 = d2;
                            bestX = nx;
                            bestY = ny;
                        }
                    }
                }
            }
            if (bestX >= 0) return { x: bestX, y: bestY };
        }
        return null;
    }

    findRandomEmptyLand(avoidPts) {
        for (let t = 0; t < 300; t++) {
            const c = REAL_COUNTRIES[(Math.random() * REAL_COUNTRIES.length) | 0];
            const p = project(c.lon, c.lat);
            const pt = this.findNearestLandSpiral(p.x, p.y, 14);
            if (!pt) continue;
            let ok = true;
            for (let i = 0; i < avoidPts.length; i++) {
                if (Math.hypot(pt.x - avoidPts[i].x, pt.y - avoidPts[i].y) < 20) {
                    ok = false;
                    break;
                }
            }
            if (ok) return pt;
        }
        for (let t = 0; t < 400; t++) {
            const x = 20 + ((Math.random() * (W - 40)) | 0);
            const y = 20 + ((Math.random() * (H - 40)) | 0);
            if (WORLD_TERRAIN[y * W + x] === 1 && this.owner[y * W + x] === 0) return { x, y };
        }
        return null;
    }

    // ---------------------------------------------------------------------
    // OYUNCU KOMUTLARI (< 1 ms TEPKİ - SIFIR TAM HARİTA TARAMASI)
    // ---------------------------------------------------------------------
    handleSpawnPoint(socketId, x, y) {
        if (this.phase !== 'spawn') return;
        const p = this.players.get(socketId);
        if (!p || !p.nationId) return;
        const nat = this.nations[p.nationId];
        if (!nat) return;

        const mx = Math.floor(Number(x));
        const my = Math.floor(Number(y));
        if (mx < 2 || mx >= W - 2 || my < 2 || my >= H - 2) return;

        const idx = my * W + mx;
        if (WORLD_TERRAIN[idx] !== 1 || (this.owner[idx] !== 0 && this.owner[idx] !== nat.id)) return;

        if (nat.placed && nat.spawnPt) {
            const ox = nat.spawnPt.x;
            const oy = nat.spawnPt.y;
            for (let dy = -8; dy <= 8; dy++) {
                const ny = oy + dy;
                if (ny < 0 || ny >= H) continue;
                const row = ny * W;
                for (let dx = -8; dx <= 8; dx++) {
                    const nx = ox + dx;
                    if (nx < 0 || nx >= W) continue;
                    if (this.owner[row + nx] === nat.id) this.setCellOwner(row + nx, 0);
                }
            }
            nat.placed = false;
        }

        if (this.claimCircle(nat.id, mx, my, 4, false) > 0) {
            nat.spawnPt = { x: mx, y: my };
            // Spawn seçimi anında binary delta olarak yayınlansın
            this.emitPixelDelta();
        }
    }

    handleAttackCommand(socketId, targetId, pct) {
        if (this.phase !== 'play') return;
        const p = this.players.get(socketId);
        if (!p || !p.nationId) return;
        const tid = Math.floor(Number(targetId));
        const clampedPct = Math.max(1, Math.min(100, Math.floor(Number(pct) || 25)));
        if (tid < 0 || tid >= this.nations.length) return;
        this.launchAttack(p.nationId, tid, clampedPct, true);
    }

    handleBoatCommand(socketId, x, y, pct) {
        if (this.phase !== 'play') return;
        const p = this.players.get(socketId);
        if (!p || !p.nationId) return;
        const mx = Math.floor(Number(x));
        const my = Math.floor(Number(y));
        const clampedPct = Math.max(1, Math.min(100, Math.floor(Number(pct) || 25)));
        if (mx < 0 || mx >= W || my < 0 || my >= H) return;
        if (this.launchBoat(p.nationId, mx, my, clampedPct)) {
            this.emitBoatsSnapshot();
        }
    }

    // ---------------------------------------------------------------------
    // TAM CEPHE GENİŞLEMESİ (SADECE AKTİF borderSet ÜZERİNDEN < 1 ms)
    // ---------------------------------------------------------------------
    hasBorderContact(attackerId, targetId) {
        const atk = this.nations[attackerId];
        if (!atk || !atk.alive || atk.borderLen === 0) return false;
        const borders = atk.borders;
        const bLen = atk.borderLen;
        for (let i = 0; i < bLen; i++) {
            const idx = borders[i];
            if (this.owner[idx] !== attackerId) continue;
            const x = idx % W;
            const y = (idx / W) | 0;
            if (x > 0 && WORLD_TERRAIN[idx - 1] === 1 && this.owner[idx - 1] === targetId) return true;
            if (x < W - 1 && WORLD_TERRAIN[idx + 1] === 1 && this.owner[idx + 1] === targetId) return true;
            if (y > 0 && WORLD_TERRAIN[idx - W] === 1 && this.owner[idx - W] === targetId) return true;
            if (y < H - 1 && WORLD_TERRAIN[idx + W] === 1 && this.owner[idx + W] === targetId) return true;
        }
        return false;
    }

    collectFrontlineRing(attackerId, targetId, use8) {
        const atk = this.nations[attackerId];
        if (!atk || !atk.alive || atk.borderLen === 0) return 0;

        const stamp = ++sharedWaveStampSeq;
        const ring = SHARED_RING;
        const maxLen = ring.length;
        const borders = atk.borders;
        const bLen = atk.borderLen;
        let ringLen = 0;

        for (let i = 0; i < bLen; i++) {
            const idx = borders[i];
            if (this.owner[idx] !== attackerId) continue;
            const x = idx % W;
            const y = (idx / W) | 0;

            if (x > 0) {
                const nb = idx - 1;
                if (WORLD_TERRAIN[nb] === 1 && this.owner[nb] === targetId && SHARED_WAVE_STAMP[nb] !== stamp && ringLen < maxLen) {
                    SHARED_WAVE_STAMP[nb] = stamp;
                    ring[ringLen++] = nb;
                }
            }
            if (x < W - 1) {
                const nb = idx + 1;
                if (WORLD_TERRAIN[nb] === 1 && this.owner[nb] === targetId && SHARED_WAVE_STAMP[nb] !== stamp && ringLen < maxLen) {
                    SHARED_WAVE_STAMP[nb] = stamp;
                    ring[ringLen++] = nb;
                }
            }
            if (y > 0) {
                const nb = idx - W;
                if (WORLD_TERRAIN[nb] === 1 && this.owner[nb] === targetId && SHARED_WAVE_STAMP[nb] !== stamp && ringLen < maxLen) {
                    SHARED_WAVE_STAMP[nb] = stamp;
                    ring[ringLen++] = nb;
                }
            }
            if (y < H - 1) {
                const nb = idx + W;
                if (WORLD_TERRAIN[nb] === 1 && this.owner[nb] === targetId && SHARED_WAVE_STAMP[nb] !== stamp && ringLen < maxLen) {
                    SHARED_WAVE_STAMP[nb] = stamp;
                    ring[ringLen++] = nb;
                }
            }

            if (use8) {
                if (x > 0 && y > 0) {
                    const nb = idx - W - 1;
                    if (WORLD_TERRAIN[nb] === 1 && this.owner[nb] === targetId && SHARED_WAVE_STAMP[nb] !== stamp && ringLen < maxLen) {
                        SHARED_WAVE_STAMP[nb] = stamp;
                        ring[ringLen++] = nb;
                    }
                }
                if (x < W - 1 && y > 0) {
                    const nb = idx - W + 1;
                    if (WORLD_TERRAIN[nb] === 1 && this.owner[nb] === targetId && SHARED_WAVE_STAMP[nb] !== stamp && ringLen < maxLen) {
                        SHARED_WAVE_STAMP[nb] = stamp;
                        ring[ringLen++] = nb;
                    }
                }
                if (x > 0 && y < H - 1) {
                    const nb = idx + W - 1;
                    if (WORLD_TERRAIN[nb] === 1 && this.owner[nb] === targetId && SHARED_WAVE_STAMP[nb] !== stamp && ringLen < maxLen) {
                        SHARED_WAVE_STAMP[nb] = stamp;
                        ring[ringLen++] = nb;
                    }
                }
                if (x < W - 1 && y < H - 1) {
                    const nb = idx + W + 1;
                    if (WORLD_TERRAIN[nb] === 1 && this.owner[nb] === targetId && SHARED_WAVE_STAMP[nb] !== stamp && ringLen < maxLen) {
                        SHARED_WAVE_STAMP[nb] = stamp;
                        ring[ringLen++] = nb;
                    }
                }
            }
        }

        return ringLen;
    }

    launchAttack(attackerId, targetId, pct, isImmediateHuman = false) {
        const atk = this.nations[attackerId];
        if (!atk || !atk.alive || atk.troops < 1 || attackerId === targetId) return false;

        const sendTroops = Math.min(atk.troops, Math.max(1, Math.floor(atk.troops * (pct / 100))));

        // Mevcut cephe dalgası varsa gücünü ekle
        for (let i = 0; i < this.waves.length; i++) {
            const wv = this.waves[i];
            if (wv.attackerId === attackerId && wv.targetId === targetId) {
                atk.troops -= sendTroops;
                wv.troops += sendTroops;
                if (isImmediateHuman) wv.ringAccum = Math.max(wv.ringAccum, 1.0);
                return true;
            }
        }

        // O(borderLen) anlık temas kontrolü (< 1 ms)
        if (!this.hasBorderContact(attackerId, targetId)) return false;

        atk.troops -= sendTroops;
        const wv = {
            attackerId,
            targetId,
            troops: sendTroops,
            // İnsan oyuncu tıkladığında ilk halka sıradaki tick'te gecikmeden başlar
            ringAccum: isImmediateHuman ? 1.0 : 0.72,
            diagAccum: 0.0,
            ringsDone: 0,
            priority: !atk.isBot ? 1 : 0
        };

        // İnsan oyuncu dalgalarını listenin önüne koy ki piksel bütçesinde öncelikli işlensin
        if (wv.priority === 1) this.waves.unshift(wv);
        else this.waves.push(wv);
        return true;
    }

    stepWaves(dt) {
        let pixelBudgetUsed = 0;

        for (let i = 0; i < this.waves.length; i++) {
            const wv = this.waves[i];
            const atk = this.nations[wv.attackerId];
            const def = wv.targetId > 0 ? this.nations[wv.targetId] : null;

            if (!atk || !atk.alive || wv.troops < 0.5 || (def && !def.alive)) {
                if (atk && atk.alive && wv.troops > 0) atk.troops += wv.troops;
                this.waves.splice(i, 1);
                i--;
                continue;
            }

            // CPU kilidini önlemek için tick başına piksel bütçesi dolduysa bot dalgalarını bir sonraki tick'e bırak
            if (wv.priority === 0 && pixelBudgetUsed >= MAX_PIXELS_PER_TICK) {
                continue;
            }

            let ringsPerSec = 5.0;
            let atkCostPerPx = 0.95;
            let defLossPerPx = 0;

            if (!def) {
                ringsPerSec = Math.min(7.2, 3.6 + Math.log10(wv.troops + 10) * 0.85);
                atkCostPerPx = 0.95;
            } else {
                const defTroops = Math.max(0, def.troops);
                const defDensity = defTroops / Math.max(1, def.tiles);

                if (defTroops < 5) {
                    ringsPerSec = 8.2;
                    atkCostPerPx = 0.85;
                    defLossPerPx = 1.0;
                } else {
                    const powerRatio = wv.troops / (defTroops + 1);
                    ringsPerSec = Math.max(1.1, Math.min(7.5, 1.3 + Math.pow(powerRatio, 0.50) * 3.3));
                    const densityCost = Math.min(50, defDensity * 0.38);
                    const penalty = powerRatio < 1
                        ? Math.min(3.2, 1 / Math.max(0.24, Math.pow(powerRatio, 0.42)))
                        : Math.max(0.56, 1 / Math.pow(powerRatio, 0.24));
                    atkCostPerPx = (1.35 + densityCost) * penalty;
                    defLossPerPx = (1.20 + densityCost * 0.88);
                }
            }

            wv.ringAccum += ringsPerSec * dt;
            if (wv.ringAccum < 1.0) continue;
            wv.ringAccum = Math.min(0.95, wv.ringAccum - 1.0);

            // Yuvarlak/organik genişleme ritmi: sqrt(2) - 1 ≈ 0.41421356
            wv.diagAccum += 0.41421356;
            const use8 = wv.diagAccum >= 1.0;
            if (use8) wv.diagAccum -= 1.0;

            const ringLen = this.collectFrontlineRing(wv.attackerId, wv.targetId, use8);
            if (ringLen === 0) {
                atk.troops += wv.troops;
                this.waves.splice(i, 1);
                i--;
                continue;
            }

            const ringCost = ringLen * atkCostPerPx;

            if (wv.troops >= ringCost) {
                for (let k = 0; k < ringLen; k++) {
                    this.setCellOwner(SHARED_RING[k], wv.attackerId);
                }
                pixelBudgetUsed += ringLen;
                wv.troops = Math.max(0, wv.troops - ringCost);
                if (def) def.troops = Math.max(0, def.troops - ringLen * defLossPerPx);
                wv.ringsDone++;
                if (wv.troops < 0.5) {
                    this.waves.splice(i, 1);
                    i--;
                }
            } else if (wv.troops >= ringCost * 0.45) {
                const ratio = wv.troops / ringCost;
                for (let k = 0; k < ringLen; k++) {
                    this.setCellOwner(SHARED_RING[k], wv.attackerId);
                }
                pixelBudgetUsed += ringLen;
                if (def) def.troops = Math.max(0, def.troops - ringLen * defLossPerPx * ratio);
                wv.troops = 0;
                this.waves.splice(i, 1);
                i--;
            } else if (wv.ringsDone === 0 && def) {
                const dmg = Math.min(def.troops, wv.troops * 0.72);
                def.troops = Math.max(0, def.troops - dmg);
                wv.troops = 0;
                this.waves.splice(i, 1);
                i--;
            } else {
                atk.troops += wv.troops;
                this.waves.splice(i, 1);
                i--;
            }
        }
    }

    // ---------------------------------------------------------------------
    // NAKİL TEKNESİ VE DENİZ ROTA BULMA (BFS)
    // ---------------------------------------------------------------------
    findNearestCoast(ownerId, tx, ty) {
        const nat = this.nations[ownerId];
        if (!nat || !nat.alive || nat.borderLen === 0) return null;
        let bestX = -1;
        let bestY = -1;
        let bestD = Infinity;
        const borders = nat.borders;
        const bLen = nat.borderLen;

        for (let i = 0; i < bLen; i++) {
            const idx = borders[i];
            const x = idx % W;
            const y = (idx / W) | 0;
            const touchesWater =
                (x > 0 && WORLD_TERRAIN[idx - 1] === 0) ||
                (x < W - 1 && WORLD_TERRAIN[idx + 1] === 0) ||
                (y > 0 && WORLD_TERRAIN[idx - W] === 0) ||
                (y < H - 1 && WORLD_TERRAIN[idx + W] === 0);
            if (touchesWater) {
                const d = (x - tx) * (x - tx) + (y - ty) * (y - ty);
                if (d < bestD) {
                    bestD = d;
                    bestX = x;
                    bestY = y;
                }
            }
        }
        return bestX >= 0 ? { x: bestX, y: bestY } : null;
    }

    findNearestWaterPx(cx, cy, maxR = 10) {
        if (cx >= 0 && cx < W && cy >= 0 && cy < H && WORLD_TERRAIN[cy * W + cx] === 0) {
            return { x: cx, y: cy };
        }
        for (let r = 1; r <= maxR; r++) {
            for (let dy = -r; dy <= r; dy++) {
                const ny = cy + dy;
                if (ny < 0 || ny >= H) continue;
                for (let dx = -r; dx <= r; dx++) {
                    if (Math.abs(dx) !== r && Math.abs(dy) !== r) continue;
                    const nx = cx + dx;
                    if (nx < 0 || nx >= W) continue;
                    if (WORLD_TERRAIN[ny * W + nx] === 0) return { x: nx, y: ny };
                }
            }
        }
        return null;
    }

    findWaterPath(sx, sy, tx, ty) {
        const snapNav = (px, py) => {
            const gx0 = Math.max(0, Math.min(NAV_W - 1, (px / NAV_SCALE) | 0));
            const gy0 = Math.max(0, Math.min(NAV_H - 1, (py / NAV_SCALE) | 0));
            if (WORLD_NAV_WATER[gy0 * NAV_W + gx0] === 1) return gy0 * NAV_W + gx0;
            for (let r = 1; r <= 5; r++) {
                for (let dy = -r; dy <= r; dy++) {
                    const ny = gy0 + dy;
                    if (ny < 0 || ny >= NAV_H) continue;
                    for (let dx = -r; dx <= r; dx++) {
                        if (Math.abs(dx) !== r && Math.abs(dy) !== r) continue;
                        const nx = gx0 + dx;
                        if (nx < 0 || nx >= NAV_W) continue;
                        const ni = ny * NAV_W + nx;
                        if (WORLD_NAV_WATER[ni] === 1) return ni;
                    }
                }
            }
            return -1;
        };

        const startNi = snapNav(sx, sy);
        const goalNi = snapNav(tx, ty);
        if (startNi < 0 || goalNi < 0) return null;
        if (startNi === goalNi) return [{ x: tx, y: ty }];

        const stamp = ++sharedNavStampSeq;
        const q = SHARED_NAV_QUEUE;
        const par = SHARED_NAV_PARENT;
        const vis = SHARED_NAV_VISITED;
        let head = 0;
        let tail = 0;

        q[tail++] = startNi;
        vis[startNi] = stamp;
        par[startNi] = -1;

        let found = false;
        while (head < tail) {
            const cur = q[head++];
            if (cur === goalNi) {
                found = true;
                break;
            }
            const cx = cur % NAV_W;
            const cy = (cur / NAV_W) | 0;

            for (let dy = -1; dy <= 1; dy++) {
                const ny = cy + dy;
                if (ny < 0 || ny >= NAV_H) continue;
                const row = ny * NAV_W;
                for (let dx = -1; dx <= 1; dx++) {
                    if (dx === 0 && dy === 0) continue;
                    const nx = cx + dx;
                    if (nx < 0 || nx >= NAV_W) continue;
                    const nb = row + nx;
                    if (WORLD_NAV_WATER[nb] === 1 && vis[nb] !== stamp) {
                        if (dx !== 0 && dy !== 0 && WORLD_NAV_WATER[cy * NAV_W + nx] === 0 && WORLD_NAV_WATER[ny * NAV_W + cx] === 0) continue;
                        vis[nb] = stamp;
                        par[nb] = cur;
                        q[tail++] = nb;
                    }
                }
            }
        }

        if (!found) return null;

        const rev = [];
        let cur = goalNi;
        while (cur !== -1 && cur !== startNi) {
            const pxIdx = WORLD_NAV_PX[cur];
            rev.push({ x: pxIdx % W, y: (pxIdx / W) | 0 });
            cur = par[cur];
        }
        rev.reverse();

        const pts = [];
        for (let i = 0; i < rev.length; i++) {
            if (i % 2 === 0 || i === rev.length - 1) pts.push(rev[i]);
        }
        pts.push({ x: tx, y: ty });
        return pts;
    }

    launchBoat(ownerId, clickX, clickY, pct) {
        const nat = this.nations[ownerId];
        if (!nat || !nat.alive || nat.troops < 10) return false;
        if (this.boats.length >= 60) return false;

        const coast = this.findNearestCoast(ownerId, clickX, clickY);
        if (!coast) return false;

        const startWater = this.findNearestWaterPx(coast.x, coast.y, 7);
        if (!startWater) return false;

        let landX = clickX;
        let landY = clickY;
        let destWater = null;

        if (WORLD_TERRAIN[clickY * W + clickX] === 0) {
            const dx = clickX - startWater.x;
            const dy = clickY - startWater.y;
            const dist = Math.hypot(dx, dy) || 1;
            const ux = dx / dist;
            const uy = dy / dist;
            let foundShore = false;
            let lastWx = clickX;
            let lastWy = clickY;

            for (let step = 4; step < 1400; step += 2) {
                const px = Math.round(startWater.x + ux * step);
                const py = Math.round(startWater.y + uy * step);
                if (px < 1 || px >= W - 1 || py < 1 || py >= H - 1) break;
                const idx = py * W + px;
                if (WORLD_TERRAIN[idx] === 0) {
                    lastWx = px;
                    lastWy = py;
                } else if (this.owner[idx] !== ownerId && step > 8) {
                    landX = px;
                    landY = py;
                    destWater = { x: lastWx, y: lastWy };
                    foundShore = true;
                    break;
                } else if (step > 8 && this.owner[idx] === ownerId) {
                    break;
                }
            }
            if (!foundShore) {
                destWater = { x: clickX, y: clickY };
                landX = -1;
                landY = -1;
            }
        } else {
            destWater = this.findNearestWaterPx(clickX, clickY, 16);
            if (!destWater) return false;
        }

        const path = this.findWaterPath(startWater.x, startWater.y, destWater.x, destWater.y);
        if (!path) return false;
        if (landX >= 0 && landY >= 0) path.push({ x: landX, y: landY });

        const sendTroops = Math.min(nat.troops, Math.max(5, Math.floor(nat.troops * (pct / 100))));
        nat.troops -= sendTroops;

        this.boats.push({
            id: this.nextBoatId++,
            ownerId,
            x: startWater.x,
            y: startWater.y,
            path,
            pathIdx: 0,
            troops: sendTroops,
            angle: Math.atan2(path[0].y - startWater.y, path[0].x - startWater.x)
        });
        return true;
    }

    findAdjacentEnemyOrNeutralLand(cx, cy, ownerId, maxR) {
        for (let r = 1; r <= maxR; r++) {
            for (let dy = -r; dy <= r; dy++) {
                const ny = cy + dy;
                if (ny < 1 || ny >= H - 1) continue;
                for (let dx = -r; dx <= r; dx++) {
                    if (Math.abs(dx) !== r && Math.abs(dy) !== r) continue;
                    const nx = cx + dx;
                    if (nx < 1 || nx >= W - 1) continue;
                    const idx = ny * W + nx;
                    if (WORLD_TERRAIN[idx] === 1 && this.owner[idx] !== ownerId) {
                        return { x: nx, y: ny };
                    }
                }
            }
        }
        return null;
    }

    performLanding(boat, lx, ly) {
        const nat = this.nations[boat.ownerId];
        if (!nat || !nat.alive) return;
        const targetOwner = this.owner[ly * W + lx];

        this.claimCircle(boat.ownerId, lx, ly, 4, true);
        const remaining = Math.max(1, Math.floor(boat.troops * 0.92));
        nat.troops += remaining;
        const pct = Math.min(100, Math.max(1, Math.round((remaining / Math.max(1, nat.troops)) * 100)));
        this.launchAttack(boat.ownerId, targetOwner, pct, !nat.isBot);
    }

    stepBoats(dt) {
        const speed = 48 * dt;

        for (let i = this.boats.length - 1; i >= 0; i--) {
            const b = this.boats[i];
            const nat = this.nations[b.ownerId];
            if (!nat || !nat.alive || b.troops <= 0) {
                this.boats.splice(i, 1);
                continue;
            }

            const wp = b.path[b.pathIdx];
            if (!wp) {
                nat.troops += b.troops;
                this.boats.splice(i, 1);
                continue;
            }

            const dx = wp.x - b.x;
            const dy = wp.y - b.y;
            const dist = Math.hypot(dx, dy);

            if (dist <= speed + 1.2) {
                b.x = wp.x;
                b.y = wp.y;
                b.pathIdx++;

                const ix = Math.max(0, Math.min(W - 1, Math.round(b.x)));
                const iy = Math.max(0, Math.min(H - 1, Math.round(b.y)));
                const cellIdx = iy * W + ix;

                if (WORLD_TERRAIN[cellIdx] === 1 && this.owner[cellIdx] !== b.ownerId) {
                    this.performLanding(b, ix, iy);
                    this.boats.splice(i, 1);
                    continue;
                }

                if (b.pathIdx >= b.path.length) {
                    const shore = this.findAdjacentEnemyOrNeutralLand(ix, iy, b.ownerId, 7);
                    if (shore) this.performLanding(b, shore.x, shore.y);
                    else nat.troops += b.troops;
                    this.boats.splice(i, 1);
                }
            } else {
                b.angle = Math.atan2(dy, dx);
                b.x += (dx / dist) * speed;
                b.y += (dy / dist) * speed;
            }
        }
    }

    // ---------------------------------------------------------------------
    // EKONOMİ (0.8s GELİR + FAİZ) VE SALDIRGANLIK TABANLI BOT YAPAY ZEKASI
    // ---------------------------------------------------------------------
    stepIncomeTick() {
        let aliveCount = 0;
        let topNation = null;

        for (let i = 1; i < this.nations.length; i++) {
            const n = this.nations[i];
            if (!n || !n.alive) continue;

            if (n.tiles <= 0) {
                n.alive = false;
                continue;
            }
            aliveCount++;
            if (!topNation || n.tiles > topNation.tiles) topNation = n;

            const maxCap = n.tiles * 100;
            const fillRatio = Math.min(1, n.troops / Math.max(1, maxCap));
            const interestRate = 0.019 * (1 - fillRatio * 0.85);
            const interest = n.troops * interestRate;
            const landIncome = n.tiles * 0.34 + 6;
            const prev = n.troops;

            n.troops = Math.min(maxCap, n.troops + interest + landIncome);
            n.lastGain = Math.max(0, n.troops - prev);

            this.refreshLabelAnchor(n);
        }

        if (this.phase === 'play' && topNation && (aliveCount <= 1 || topNation.tiles / TOTAL_WORLD_LAND >= 0.90)) {
            this.phase = 'ended';
            this.winnerInfo = {
                id: topNation.id,
                name: topNation.name,
                color: topNation.color,
                isBot: topNation.isBot,
                pct: ((topNation.tiles / TOTAL_WORLD_LAND) * 100).toFixed(1)
            };
            this.io.to(this.code).emit('match_ended', this.winnerInfo);
        }
    }

    computeBotCooldown(agg) {
        if (agg <= 0) return 1.1 + Math.random() * 1.0;        // Pasif: sadece boş yayılım temposu
        if (agg <= 0.40) return 2.1 + Math.random() * 1.6;     // Sakin (%1-%40): seyrek karar
        if (agg <= 0.75) return 0.9 + Math.random() * 1.1;     // Dengeli (%41-%75): normal tempo
        return 0.35 + Math.random() * 0.55;                    // Agresif / Kaos (%76-%100): çok seri
    }

    stepBots(dt) {
        const agg = this.settings.botAggression; // 0.0 .. 1.0

        for (let i = 1; i < this.nations.length; i++) {
            const bot = this.nations[i];
            if (!bot || !bot.alive || !bot.isBot || bot.borderLen === 0) continue;

            bot.aiCd -= dt;
            if (bot.aiCd > 0) continue;
            bot.aiCd = this.computeBotCooldown(agg);

            const maxCap = bot.tiles * 100;
            if (bot.troops < 35) continue;

            let hasNeutral = false;
            let bestEnemy = 0;
            let bestEnemyScore = Infinity;

            const samples = Math.min(24, bot.borderLen);
            for (let s = 0; s < samples; s++) {
                const idx = bot.borders[(Math.random() * bot.borderLen) | 0];
                const x = idx % W;
                const y = (idx / W) | 0;
                const nbs = [
                    x > 0 ? idx - 1 : -1,
                    x < W - 1 ? idx + 1 : -1,
                    y > 0 ? idx - W : -1,
                    y < H - 1 ? idx + W : -1
                ];
                for (let k = 0; k < 4; k++) {
                    const nb = nbs[k];
                    if (nb < 0 || WORLD_TERRAIN[nb] !== 1) continue;
                    const oid = this.owner[nb];
                    if (oid === 0) {
                        hasNeutral = true;
                    } else if (oid !== bot.id && agg > 0) {
                        const enemy = this.nations[oid];
                        if (enemy && enemy.alive) {
                            const score = enemy.troops * (0.85 + Math.random() * 0.35);
                            if (score < bestEnemyScore) {
                                bestEnemyScore = score;
                                bestEnemy = oid;
                            }
                        }
                    }
                }
            }

            // 1) Boş topraklara yayılma (tüm saldırganlık seviyelerinde aktif)
            if (hasNeutral) {
                const neutralPct = agg >= 0.76
                    ? 24 + Math.floor(Math.random() * 14)
                    : 18 + Math.floor(Math.random() * 14);
                this.launchAttack(bot.id, 0, neutralPct, false);
                continue;
            }

            // %0 (Pasif): Boş toprak bittikten sonra başka ülkelere/oyunculara ASLA saldırmaz
            if (agg <= 0) continue;

            // 2) Komşu ülkelere saldırı kararları (saldırganlık seviyesine göre belirgin fark)
            if (bestEnemy > 0) {
                const enemy = this.nations[bestEnemy];
                let shouldAttack = false;
                let sendPct = 20;

                if (agg <= 0.40) {
                    // SAKİN (%1 - %40): Yalnızca çok daha zayıf komşulara küçük %10-%20 oranla saldır
                    const ratioThreshold = 1.95 - (agg / 0.40) * 0.45; // 1.95x .. 1.50x üstünlük şartı
                    if (bot.troops > enemy.troops * ratioThreshold && bot.troops > maxCap * 0.45) {
                        shouldAttack = Math.random() < (0.25 + agg * 0.9);
                        sendPct = 10 + Math.floor(Math.random() * 11); // %10 - %20
                    }
                } else if (agg <= 0.75) {
                    // DENGELİ (%41 - %75): Normal Territorial.io temposu (%20 - %35)
                    const t = (agg - 0.40) / 0.35; // 0..1
                    shouldAttack =
                        bot.troops > maxCap * (0.62 - t * 0.14) ||
                        bot.troops > enemy.troops * (1.15 - t * 0.25) ||
                        Math.random() < (0.08 + t * 0.12);
                    sendPct = 20 + Math.floor(Math.random() * 16); // %20 - %35
                } else {
                    // AGRESİF / KAOS (%76 - %100): Eşit veya biraz güçlü rakiplere bile %30-%50 ile dal
                    const t = (agg - 0.75) / 0.25; // 0..1
                    shouldAttack =
                        bot.troops > maxCap * (0.36 - t * 0.14) ||
                        bot.troops > enemy.troops * (0.90 - t * 0.28) ||
                        Math.random() < (0.26 + t * 0.34);
                    sendPct = 30 + Math.floor(Math.random() * 21); // %30 - %50
                }

                if (shouldAttack) {
                    this.launchAttack(bot.id, bestEnemy, sendPct, false);
                    continue;
                }
            }

            // 3) Deniz aşırı nakil teknesi çıkarmaları (saldırganlığa göre ölçekli)
            let boatChance = 0;
            let boatPct = 20;
            let boatLimit = 22;

            if (agg <= 0.40) {
                boatChance = 0.015 * (agg / 0.40);
                boatPct = 15;
                boatLimit = 10;
            } else if (agg <= 0.75) {
                boatChance = 0.07;
                boatPct = 24;
                boatLimit = 24;
            } else {
                boatChance = 0.18 + ((agg - 0.75) / 0.25) * 0.14;
                boatPct = 34;
                boatLimit = 42;
            }

            if (bot.troops > 480 && this.boats.length < boatLimit && Math.random() < boatChance) {
                const bx = bot.cx || 600;
                const by = bot.cy || 325;
                for (let t = 0; t < 8; t++) {
                    const tx = Math.max(12, Math.min(W - 13, Math.round(bx + (Math.random() - 0.5) * 340)));
                    const ty = Math.max(12, Math.min(H - 13, Math.round(by + (Math.random() - 0.5) * 230)));
                    const tidx = ty * W + tx;
                    if (WORLD_TERRAIN[tidx] === 1 && this.owner[tidx] !== bot.id) {
                        if (this.findNearestWaterPx(tx, ty, 8)) {
                            if (this.launchBoat(bot.id, tx, ty, boatPct)) break;
                        }
                    }
                }
            }
        }
    }

    // ---------------------------------------------------------------------
    // ANA TİK VE HAM BİNARY (32-BIT) DELTA YAYINI (14 Hz / 3.5 Hz)
    // ---------------------------------------------------------------------
    tick() {
        if (this.players.size === 0) return;

        if (this.phase === 'lobby') {
            if (this.lobbyTimer > 0) {
                this.lobbyTimer -= FIXED_DT;
                const sec = Math.max(0, Math.ceil(this.lobbyTimer));
                if (sec !== this.lastBroadcastSec) {
                    this.lastBroadcastSec = sec;
                    this.broadcastLobbyState();
                }
                if (this.lobbyTimer <= 0) this.startSpawnPhase(null);
            }
            return;
        }

        if (this.phase === 'spawn') {
            this.spawnTimer -= FIXED_DT;
            const sec = Math.max(0, Math.ceil(this.spawnTimer));
            if (sec !== this.lastBroadcastSec) {
                this.lastBroadcastSec = sec;
                this.io.to(this.code).emit('spawn_timer', sec);
            }
            if (this.pendingDirty.length > 0) {
                this.emitPixelDelta();
                this.emitStatsSnapshot(false);
            }
            if (this.spawnTimer <= 0) this.beginMatch();
            return;
        }

        if (this.phase === 'play') {
            this.tickCounter++;

            this.stepWaves(FIXED_DT);
            this.stepBoats(FIXED_DT);
            this.stepBots(FIXED_DT);

            this.incomeTimer += FIXED_DT;
            let incomeTicked = false;
            if (this.incomeTimer >= INCOME_INTERVAL) {
                this.incomeTimer -= INCOME_INTERVAL;
                this.stepIncomeTick();
                incomeTicked = true;
            }

            // 1) Değişen pikselleri anında ham 32-bit binary ArrayBuffer olarak yolla
            this.emitPixelDelta();

            // 2) Aktif nakil teknelerini 7 Hz'de yolla (aktif tekne yoksa sıfır paket)
            if (this.tickCounter % BOATS_EVERY_N_TICKS === 0) {
                if (this.boats.length > 0 || this.hadBoatsLastEmit) {
                    this.emitBoatsSnapshot();
                }
            }

            // 3) Ülke asker sayıları & skor tablosunu saniyede ~3.5 kez yolla
            if (incomeTicked || this.tickCounter % STATS_EVERY_N_TICKS === 0) {
                this.emitStatsSnapshot(incomeTicked);
            }
        }
    }

    // Ham Uint32Array (Buffer): packed = (pixelIndex << 10) | ownerId
    emitPixelDelta() {
        const list = this.pendingDirty;
        if (list.length === 0) return;

        const stamp = ++sharedDedupSeq;
        const unique = [];
        for (let i = 0; i < list.length; i++) {
            const idx = list[i];
            if (SHARED_DEDUP_STAMP[idx] !== stamp) {
                SHARED_DEDUP_STAMP[idx] = stamp;
                unique.push(idx);
            }
        }
        list.length = 0;

        if (unique.length === 0) return;

        const packedArr = new Uint32Array(unique.length);
        for (let i = 0; i < unique.length; i++) {
            const idx = unique[i];
            packedArr[i] = ((idx << 10) | (this.owner[idx] & 0x3FF)) >>> 0;
        }

        const buf = Buffer.from(packedArr.buffer, packedArr.byteOffset, packedArr.byteLength);
        this.io.to(this.code).emit('px', buf);
    }

    emitBoatsSnapshot() {
        this.hadBoatsLastEmit = this.boats.length > 0;
        const boatsData = [];
        for (let i = 0; i < this.boats.length; i++) {
            const b = this.boats[i];
            boatsData.push([
                b.id,
                b.ownerId,
                Math.round(b.x * 10) / 10,
                Math.round(b.y * 10) / 10,
                Math.floor(b.troops),
                Math.round(b.angle * 100) / 100
            ]);
        }
        this.io.to(this.code).emit('boats', boatsData);
    }

    emitStatsSnapshot(incomeTicked) {
        const nationStats = [];
        for (let i = 1; i < this.nations.length; i++) {
            const n = this.nations[i];
            if (!n || !n.alive) continue;
            nationStats.push([
                n.id,
                Math.floor(n.troops),
                n.tiles,
                Math.round(n.labelX || n.cx),
                Math.round(n.labelY || n.cy),
                Math.floor(n.lastGain)
            ]);
        }
        this.io.to(this.code).emit('stats', {
            n: nationStats,
            p: Math.min(1, this.incomeTimer / INCOME_INTERVAL),
            inc: incomeTicked ? 1 : 0
        });
    }

    serializeNationsMeta() {
        const out = [];
        for (let i = 1; i < this.nations.length; i++) {
            const n = this.nations[i];
            if (!n) continue;
            out.push({
                id: n.id,
                name: n.name,
                color: n.color,
                isBot: n.isBot
            });
        }
        return out;
    }

    broadcastNationsMeta() {
        this.io.to(this.code).emit('nations_meta', this.serializeNationsMeta());
    }

    broadcastLobbyState() {
        const playersList = [];
        for (const p of this.players.values()) {
            playersList.push({
                socketId: p.socketId,
                name: p.name,
                color: p.color,
                isHost: p.socketId === this.hostSocketId
            });
        }
        this.io.to(this.code).emit('lobby_state', {
            code: this.code,
            isPublic: this.isPublic,
            phase: this.phase,
            hostSocketId: this.hostSocketId,
            settings: this.settings,
            lobbyTimer: Math.max(0, Math.ceil(this.lobbyTimer)),
            players: playersList
        });
    }

    sendFullSyncTo(socket) {
        const player = this.players.get(socket.id);
        socket.emit('room_joined', {
            code: this.code,
            isPublic: this.isPublic,
            phase: this.phase,
            mySocketId: socket.id,
            myNationId: player ? player.nationId : 0,
            hostSocketId: this.hostSocketId,
            settings: this.settings,
            spawnTimer: Math.max(0, Math.ceil(this.spawnTimer)),
            width: W,
            height: H,
            totalLand: TOTAL_WORLD_LAND,
            ownerRle: encodeRLEBuffer(this.owner),
            nationsMeta: this.serializeNationsMeta(),
            winnerInfo: this.winnerInfo
        });
    }
}

// =========================================================================
// 6. EXPRESS & WEBSOCKET-ONLY SOCKET.IO SUNUCUSU
// =========================================================================
const app = express();
const server = http.createServer(app);
const io = new Server(server, {
    // HTTP polling tamamen devre dışı; yalnızca düşük gecikmeli ham WebSocket
    transports: ['websocket'],
    allowUpgrades: false,
    perMessageDeflate: false,
    maxHttpBufferSize: 1e6,
    pingInterval: 20000,
    pingTimeout: 20000
});

app.use(express.static(path.join(__dirname, 'public')));

app.get('/health', (_req, res) => {
    res.json({ ok: true, rooms: rooms.size, map: `${W}x${H}`, tickRate: TICK_RATE });
});

const rooms = new Map();
const socketRoom = new Map();

function generateRoomCode() {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    for (let attempt = 0; attempt < 50; attempt++) {
        let code = '';
        for (let i = 0; i < 5; i++) code += chars[(Math.random() * chars.length) | 0];
        if (!rooms.has(code)) return code;
    }
    return 'R' + Math.floor(1000 + Math.random() * 9000);
}

function findOrCreatePublicRoom() {
    for (const room of rooms.values()) {
        if (room.isPublic && (room.phase === 'lobby' || room.phase === 'spawn') && room.getHumanCount() < 32) {
            return room;
        }
    }
    const code = 'GENEL-' + Math.floor(100 + Math.random() * 900);
    const room = new GameRoom(code, true, io);
    rooms.set(code, room);
    return room;
}

function leaveCurrentRoom(socket) {
    const code = socketRoom.get(socket.id);
    if (!code) return;
    socketRoom.delete(socket.id);
    socket.leave(code);
    const room = rooms.get(code);
    if (room) room.removePlayer(socket.id);
}

io.on('connection', (socket) => {
    // İlk bağlantıda tek seferlik RLE dünya kara haritası
    socket.emit('terrain_init', {
        width: W,
        height: H,
        totalLand: TOTAL_WORLD_LAND,
        terrainRle: WORLD_TERRAIN_RLE
    });

    // Hafif canlı Ping (ms) ölçümü
    socket.on('ping_check', (clientTs) => {
        socket.emit('pong_check', clientTs);
    });

    socket.on('quick_play', ({ name, color } = {}) => {
        leaveCurrentRoom(socket);
        const room = findOrCreatePublicRoom();
        socketRoom.set(socket.id, room.code);
        room.addPlayer(socket, name, color);
    });

    socket.on('create_room', ({ name, color, botAggression } = {}) => {
        leaveCurrentRoom(socket);
        const code = generateRoomCode();
        const room = new GameRoom(code, false, io);
        if (botAggression !== undefined) {
            room.settings.botAggression = clampAggression(botAggression);
        }
        rooms.set(code, room);
        socketRoom.set(socket.id, code);
        room.addPlayer(socket, name, color);
    });

    socket.on('join_room', ({ code, name, color } = {}) => {
        const cleanCode = String(code || '').trim().toUpperCase();
        const room = rooms.get(cleanCode);
        if (!room) {
            socket.emit('error_msg', `"${cleanCode}" kodlu oda bulunamadı.`);
            return;
        }
        if (room.phase === 'play' || room.phase === 'ended') {
            socket.emit('error_msg', 'Bu odada maç zaten başlamış.');
            return;
        }
        if (room.getHumanCount() >= 32) {
            socket.emit('error_msg', 'Oda dolu.');
            return;
        }
        leaveCurrentRoom(socket);
        socketRoom.set(socket.id, room.code);
        room.addPlayer(socket, name, color);
    });

    socket.on('leave_room', () => {
        leaveCurrentRoom(socket);
    });

    socket.on('set_bot_count', (count) => {
        const room = rooms.get(socketRoom.get(socket.id));
        if (room) room.setBotCount(socket.id, count);
    });

    socket.on('set_bot_aggression', (val) => {
        const room = rooms.get(socketRoom.get(socket.id));
        if (room) room.setBotAggression(socket.id, val);
    });

    socket.on('start_game', () => {
        const room = rooms.get(socketRoom.get(socket.id));
        if (room) room.startSpawnPhase(socket.id);
    });

    socket.on('skip_spawn', () => {
        const room = rooms.get(socketRoom.get(socket.id));
        if (room) room.skipSpawnPhase(socket.id);
    });

    socket.on('return_lobby', () => {
        const room = rooms.get(socketRoom.get(socket.id));
        if (room) room.returnToLobby(socket.id);
    });

    socket.on('spawn_point', ({ x, y } = {}) => {
        const room = rooms.get(socketRoom.get(socket.id));
        if (room) room.handleSpawnPoint(socket.id, x, y);
    });

    socket.on('attack', ({ targetId, pct } = {}) => {
        const room = rooms.get(socketRoom.get(socket.id));
        if (room) room.handleAttackCommand(socket.id, targetId, pct);
    });

    socket.on('boat', ({ x, y, pct } = {}) => {
        const room = rooms.get(socketRoom.get(socket.id));
        if (room) room.handleBoatCommand(socket.id, x, y, pct);
    });

    socket.on('disconnect', () => {
        leaveCurrentRoom(socket);
    });
});

// Sabit 14 Hz Sunucu Simülasyon Döngüsü + Boş Oda Temizliği
setInterval(() => {
    const now = Date.now();
    for (const [code, room] of rooms.entries()) {
        if (room.players.size === 0 && room.emptySince && now - room.emptySince > 5000) {
            rooms.delete(code);
            continue;
        }
        room.tick();
    }
}, TICK_MS);

server.listen(PORT, () => {
    console.log(`[Sunucu] Territorial Arena Online (WebSocket-Only, ${TICK_RATE} Hz) -> http://localhost:${PORT}`);
});
