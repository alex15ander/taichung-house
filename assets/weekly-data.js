(function () {
  'use strict';

  const SHEET = '1Rz3FfQ2l2C0G9LT-VaM-WVZ2TjgTaiMnR8ehdhOQD-M';
  const MAX_CHUNKS = 2000;
  const MAX_BYTES = 15000000;
  const MAX_CELL_LEN = 20005;

  const TAICHUNG_29 = new Set([
    '中區', '東區', '南區', '西區', '北區', '西屯區', '南屯區', '北屯區',
    '豐原區', '東勢區', '大甲區', '清水區', '沙鹿區', '梧棲區', '后里區',
    '神岡區', '潭子區', '大雅區', '新社區', '石岡區', '外埔區', '大安區',
    '烏日區', '大肚區', '龍井區', '霧峰區', '太平區', '大里區', '和平區'
  ]);
  const SUMMARY_TYPES = new Set(['全部', '大樓', '透天', '公寓']);
  const SUMMARY_AGES = new Set(['全部', '5年內', '6~20年', '20年以上']);
  const COMP_TYPES = new Set(['電梯大樓', '華廈', '透天', '公寓']);
  const RENT_TYPE_IDS = new Set(['all', '整棟(戶)出租', '獨立套房', '分租套房', '分層出租', '分租雅房']);

  const SUMMARY_KEYS = new Set([
    'updated_season', 'generated_at', 'latest_month', 'latest_complete_month',
    'partial_months', 'total_raw', 'total_clean', 'season_range', 'districts', 'data'
  ]);
  const COMPS_KEYS = new Set([
    'source', 'generated_at', 'latest_season', 'window_start',
    'window_end', 'ping_factor', 'n', 'rows'
  ]);
  const RENT_KEYS = new Set([
    'source', 'source_url', 'city', 'city_code', 'file', 'generated_at',
    'checked_at', 'window_start', 'window_end', 'window_note', 'ping_factor',
    'districts', 'rental_types', 'universes', 'thresholds', 'social_definition',
    'filters', 'n_universe', 'stats', 'n_raw_concat', 'n_dedup',
    'n_window_city_unfiltered', 'road_unparsed'
  ]);

  function todayIso() {
    // Compare against Taipei calendar date (+08:00)
    const now = new Date(Date.now() + 8 * 3600 * 1000);
    return now.toISOString().slice(0, 10);
  }

  function iso(s) {
    return typeof s === 'string' &&
      /^\d{4}-\d{2}-\d{2}$/.test(s) &&
      !Number.isNaN(Date.parse(s)) &&
      new Date(s).toISOString().slice(0, 10) === s;
  }

  function validRocYm(s) {
    if (typeof s !== 'string' || !/^\d{2,3}\/(0[1-9]|1[0-2])$/.test(s)) return false;
    const y = Number(s.split('/')[0]);
    return y >= 100 && y <= 200;
  }

  function rocYmToNum(s) {
    const parts = s.split('/');
    return Number(parts[0]) * 12 + Number(parts[1]);
  }

  function rocYmToIsoMonthStart(s) {
    const parts = s.split('/');
    const y = Number(parts[0]) + 1911;
    const m = parts[1];
    return String(y).padStart(4, '0') + '-' + m + '-01';
  }

  function isoTimestampMs(s) {
    if (typeof s !== 'string' || !s) return null;
    const t = Date.parse(s);
    return Number.isNaN(t) ? null : t;
  }

  function summaryMaxYm(d) {
    const arr = d && d.data && d.data['全區'] && d.data['全區']['全部'] && d.data['全區']['全部']['全部'];
    if (!Array.isArray(arr) || !arr.length) return null;
    let best = null;
    let bestVal = -1;
    for (let i = 0; i < arr.length; i++) {
      const m = arr[i] && arr[i].m;
      if (validRocYm(m)) {
        const v = rocYmToNum(m);
        if (v > bestVal) { bestVal = v; best = m; }
      }
    }
    return best;
  }

  function validateRentBucket(b, requireNPing) {
    if (!b || typeof b !== 'object') return false;
    if (!Number.isInteger(b.n) || b.n <= 0) return false;
    const mKeys = ['month_p25', 'month_p50', 'month_p75'];
    for (let i = 0; i < mKeys.length; i++) {
      const v = b[mKeys[i]];
      if (!Number.isFinite(v) || v <= 0 || v > 500000) return false;
    }
    if (b.month_p25 > b.month_p50 || b.month_p50 > b.month_p75) return false;
    const pKeys = ['ping_p25', 'ping_p50', 'ping_p75'];
    const anyPing = pKeys.some(k => b[k] !== null && b[k] !== undefined);
    if (anyPing) {
      for (let i = 0; i < pKeys.length; i++) {
        const v = b[pKeys[i]];
        if (!Number.isFinite(v) || v <= 0 || v > 50000) return false;
      }
      if (b.ping_p25 > b.ping_p50 || b.ping_p50 > b.ping_p75) return false;
    }
    if (requireNPing && (!Number.isInteger(b.n_ping) || b.n_ping < 0 || b.n_ping > b.n)) return false;
    return true;
  }

  function validate(name, d, f) {
    if (!d || typeof d !== 'object') return false;
    const today = todayIso();

    if (name === 'summary') {
      if (!Object.keys(d).every(k => SUMMARY_KEYS.has(k))) return false;
      if (typeof d.updated_season !== 'string' || d.updated_season.length > 30) return false;
      if (!Array.isArray(d.districts) || d.districts.length !== 30 || d.districts[0] !== '全區') return false;
      for (let i = 1; i < d.districts.length; i++) {
        if (!TAICHUNG_29.has(d.districts[i])) return false;
      }
      if (!d.data || typeof d.data !== 'object') return false;
      const allSeries = d.data['全區'] && d.data['全區']['全部'] && d.data['全區']['全部']['全部'];
      if (!Array.isArray(allSeries) || allSeries.length < 12) return false;

      let totalAllCount = 0;
      const distKeys = Object.keys(d.data);
      if (distKeys.length < 20 || distKeys.length > 30) return false;
      for (let i = 0; i < distKeys.length; i++) {
        const dk = distKeys[i];
        if (dk !== '全區' && !TAICHUNG_29.has(dk)) return false;
        const tmap = d.data[dk];
        if (!tmap || typeof tmap !== 'object') return false;
        const tKeys = Object.keys(tmap);
        for (let j = 0; j < tKeys.length; j++) {
          const tk = tKeys[j];
          if (!SUMMARY_TYPES.has(tk)) return false;
          const amap = tmap[tk];
          if (!amap || typeof amap !== 'object') return false;
          const aKeys = Object.keys(amap);
          for (let k = 0; k < aKeys.length; k++) {
            const ak = aKeys[k];
            if (!SUMMARY_AGES.has(ak)) return false;
            const list = amap[ak];
            if (!Array.isArray(list)) return false;
            for (let idx = 0; idx < list.length; idx++) {
              const it = list[idx];
              if (!it || typeof it !== 'object') return false;
              const ik = Object.keys(it);
              if (ik.length > 4 || !ik.every(x => x === 'm' || x === 'c' || x === 'med' || x === 'avg')) return false;
              if (!validRocYm(it.m) || !Number.isInteger(it.c) || it.c < 0) return false;
              if (it.med !== null && (!Number.isFinite(it.med) || it.med < 0.5 || it.med > 300)) return false;
              if (it.avg !== null && (!Number.isFinite(it.avg) || it.avg < 0.5 || it.avg > 300)) return false;
              if (dk === '全區' && tk === '全部' && ak === '全部') totalAllCount += it.c;
            }
          }
        }
      }

      if (!Number.isInteger(d.total_clean) || d.total_clean !== totalAllCount || d.total_clean < 10000) return false;
      const maxYm = summaryMaxYm(d);
      if (!maxYm || (d.latest_month && d.latest_month !== maxYm)) return false;
      if (d.latest_complete_month !== undefined && (!validRocYm(d.latest_complete_month) || rocYmToNum(d.latest_complete_month) > rocYmToNum(maxYm))) return false;
      if (d.partial_months !== undefined) {
        if (!Array.isArray(d.partial_months) || d.partial_months.length > 6) return false;
        for (let i = 0; i < d.partial_months.length; i++) {
          const pm = d.partial_months[i];
          if (!pm || typeof pm !== 'object' || Object.keys(pm).some(k => k !== 'm' && k !== 'c')) return false;
          if (!validRocYm(pm.m) || !Number.isInteger(pm.c) || pm.c < 0) return false;
        }
      }
      const manifestDate = rocYmToIsoMonthStart(maxYm);
      if (!iso(manifestDate) || manifestDate > today) return false;

      // Strict anti-downgrade vs fallback
      if (f && f.data) {
        const fbMaxYm = summaryMaxYm(f);
        if (fbMaxYm) {
          const cmp = rocYmToNum(maxYm) - rocYmToNum(fbMaxYm);
          if (cmp < 0) return false;
          if (cmp === 0) {
            const dTs = isoTimestampMs(d.generated_at);
            const fTs = isoTimestampMs(f.generated_at);
            if (dTs !== null && fTs !== null && dTs < fTs) return false;
          }
        }
      }
      return true;
    }

    if (name === 'comps') {
      if (!Object.keys(d).every(k => COMPS_KEYS.has(k))) return false;
      if (typeof d.source !== 'string' || d.source.length > 100) return false;
      if (!validRocYm(d.window_start) || !validRocYm(d.window_end)) return false;
      const ws = rocYmToNum(d.window_start);
      const we = rocYmToNum(d.window_end);
      if (ws > we) return false;
      const manifestDate = rocYmToIsoMonthStart(d.window_end);
      if (!iso(manifestDate) || manifestDate > today) return false;
      if (!Number.isFinite(d.ping_factor) || d.ping_factor <= 0) return false;
      if (!Array.isArray(d.rows) || !Number.isInteger(d.n) || d.n !== d.rows.length || d.n < 1000 || d.n > 100000) return false;

      for (let i = 0; i < d.rows.length; i++) {
        const r = d.rows[i];
        if (!Array.isArray(r) || r.length !== 7) return false;
        if (!TAICHUNG_29.has(r[0])) return false;
        if (!COMP_TYPES.has(r[1])) return false;
        if (r[2] !== null && (!Number.isFinite(r[2]) || r[2] < 0 || r[2] > 150)) return false;
        if (!Number.isFinite(r[3]) || r[3] <= 0 || r[3] > 20000) return false;
        if (!Number.isFinite(r[4]) || r[4] < 0.5 || r[4] > 300) return false;
        if (!Number.isFinite(r[5]) || r[5] < 1 || r[5] > 5000000) return false;
        if (!validRocYm(r[6])) return false;
        const rv = rocYmToNum(r[6]);
        if (rv < ws || rv > we) return false;
      }

      // Strict anti-downgrade vs fallback
      if (f && validRocYm(f.window_end)) {
        const cmp = we - rocYmToNum(f.window_end);
        if (cmp < 0) return false;
        if (cmp === 0) {
          const dTs = isoTimestampMs(d.generated_at);
          const fTs = isoTimestampMs(f.generated_at);
          if (dTs !== null && fTs !== null && dTs < fTs) return false;
        }
      }
      return true;
    }

    if (name === 'rent') {
      if (!Object.keys(d).every(k => RENT_KEYS.has(k))) return false;
      if (!iso(d.window_start) || !iso(d.window_end) || d.window_start > d.window_end) return false;
      if (d.window_end > today) return false;
      if (d.checked_at && (!iso(d.checked_at) || d.checked_at > today)) return false;
      if (!Array.isArray(d.districts) || d.districts.length !== 8 || !d.districts.every(x => TAICHUNG_29.has(x))) return false;
      if (f && Array.isArray(f.districts) && JSON.stringify(d.districts) !== JSON.stringify(f.districts)) return false;
      if (!d.n_universe || !Number.isInteger(d.n_universe.all) || !Number.isInteger(d.n_universe.ex_social) || !Number.isInteger(d.n_universe.social)) return false;
      if (d.n_universe.all < 1000 || d.n_universe.ex_social + d.n_universe.social !== d.n_universe.all) return false;
      if (!d.stats || !d.stats.all || !d.stats.ex_social) return false;

      const expectedKeys = ['八區合計'].concat(d.districts);
      const univs = ['all', 'ex_social'];
      for (let u = 0; u < univs.length; u++) {
        const uObj = d.stats[univs[u]];
        if (!uObj || typeof uObj !== 'object') return false;
        for (let i = 0; i < expectedKeys.length; i++) {
          const dk = expectedKeys[i];
          const entry = uObj[dk];
          if (!entry || !entry.district || !entry.district.all) return false;
          const dtKeys = Object.keys(entry.district);
          for (let j = 0; j < dtKeys.length; j++) {
            const tk = dtKeys[j];
            if (!RENT_TYPE_IDS.has(tk)) return false;
            if (!validateRentBucket(entry.district[tk], tk === 'all')) return false;
          }
          if (entry.roads && typeof entry.roads === 'object') {
            const rNames = Object.keys(entry.roads);
            if (rNames.length > 2000) return false;
            for (let rIdx = 0; rIdx < rNames.length; rIdx++) {
              const rn = rNames[rIdx];
              if (typeof rn !== 'string' || rn.length > 60) return false;
              const rMap = entry.roads[rn];
              if (!rMap || typeof rMap !== 'object') return false;
              const rtKeys = Object.keys(rMap);
              for (let k = 0; k < rtKeys.length; k++) {
                if (!RENT_TYPE_IDS.has(rtKeys[k]) || !validateRentBucket(rMap[rtKeys[k]], false)) return false;
              }
            }
          }
        }
      }

      if (d.stats.all['八區合計'].district.all.n !== d.n_universe.all) return false;
      if (d.stats.ex_social['八區合計'].district.all.n !== d.n_universe.ex_social) return false;

      // Strict anti-downgrade vs fallback
      if (f && iso(f.window_end)) {
        if (d.window_end < f.window_end) return false;
        if (d.window_end === f.window_end) {
          const dTs = isoTimestampMs(d.generated_at);
          const fTs = isoTimestampMs(f.generated_at);
          if (dTs !== null && fTs !== null && dTs < fTs) return false;
        }
      }
      return true;
    }

    return false;
  }

  function expectedHeaderMeta(name, d) {
    if (name === 'summary') {
      const maxYm = summaryMaxYm(d);
      return { date: rocYmToIsoMonthStart(maxYm), total: d.total_clean };
    }
    if (name === 'comps') {
      return { date: rocYmToIsoMonthStart(d.window_end), total: d.n };
    }
    if (name === 'rent') {
      return { date: d.window_end, total: d.n_universe.all };
    }
    return null;
  }

  function cells(csv) {
    // Exactly one ASCII cell per row. Reject any unexpected CSV structure.
    return csv.trim().split(/\r?\n/).map(line => {
      const s = line.startsWith('"') && line.endsWith('"') ? line.slice(1, -1) : line;
      if (!/^[A-Za-z0-9_:+/=.\-]+$/.test(s)) throw Error('bad row');
      return s;
    });
  }

  async function decode(csv, name, fallback) {
    const [header, ...rows] = cells(csv);
    const h = header.split(':');
    if (
      h.length !== 7 ||
      h[0] !== 'ecard-v1' ||
      h[1] !== name ||
      !iso(h[2]) ||
      !/^[a-f0-9]{64}$/.test(h[3]) ||
      !/^[1-9][0-9]*$/.test(h[4]) ||
      !/^[1-9][0-9]*$/.test(h[5]) ||
      +h[4] !== rows.length ||
      rows.length > MAX_CHUNKS ||
      +h[5] > MAX_BYTES ||
      !/^[1-9][0-9]*$/.test(h[6])
    ) {
      throw Error('bad header');
    }

    const enc = rows.map((r, i) => {
      const prefix = String(i + 1).padStart(4, '0') + ':';
      if (!r.startsWith(prefix) || r.length > MAX_CELL_LEN) throw Error('bad sequence');
      return r.slice(prefix.length);
    }).join('');

    const bin = atob(enc);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    if (bytes.length !== +h[5]) throw Error('bad length');

    const digest = await crypto.subtle.digest('SHA-256', bytes);
    const hash = Array.from(new Uint8Array(digest), x => x.toString(16).padStart(2, '0')).join('');
    if (hash !== h[3]) throw Error('bad checksum');

    const d = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
    if (!validate(name, d, fallback)) throw Error('bad dataset');

    const meta = expectedHeaderMeta(name, d);
    if (!meta || meta.date !== h[2] || meta.total !== +h[6]) throw Error('bad manifest reconcile');
    return d;
  }

  async function load(name, fallback, opts) {
    const timeoutMs = (opts && Number.isFinite(opts.timeoutMs) && opts.timeoutMs > 0)
      ? opts.timeoutMs
      : (name === 'summary' ? 8000 : 3500);
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const u = 'https://docs.google.com/spreadsheets/d/' + SHEET +
        '/gviz/tq?tqx=out:csv&headers=0&sheet=' + encodeURIComponent('週更_' + name) +
        '&t=' + Date.now();
      const response = await fetch(u, {
        cache: 'no-store',
        credentials: 'omit',
        signal: controller.signal
      });
      if (!response.ok) throw Error('HTTP ' + response.status);
      const data = await decode(await response.text(), name, fallback);
      return { data, live: true };
    } catch (err) {
      return { data: fallback, live: false, error: err && err.message ? err.message : 'failed' };
    } finally {
      clearTimeout(timer);
    }
  }

  window.ecardWeekly = {
    SHEET,
    load,
    validate,
    decode,
    rocYmToNum,
    rocYmToIsoMonthStart
  };
})();
