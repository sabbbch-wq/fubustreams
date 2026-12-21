var FubuTsAdDetector = (() => {
  var __defProp = Object.defineProperty;
  var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
  var __getOwnPropNames = Object.getOwnPropertyNames;
  var __hasOwnProp = Object.prototype.hasOwnProperty;
  var __export = (target, all) => {
    for (var name in all)
      __defProp(target, name, { get: all[name], enumerable: true });
  };
  var __copyProps = (to, from, except, desc) => {
    if (from && typeof from === "object" || typeof from === "function") {
      for (let key of __getOwnPropNames(from))
        if (!__hasOwnProp.call(to, key) && key !== except)
          __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
    }
    return to;
  };
  var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

  // ../../../.gemini/antigravity/brain/aa3bbb24-c8b1-48af-af54-8823a22cbfd0/scratch/TsPtsAdDetector.ts
  var TsPtsAdDetector_exports = {};
  __export(TsPtsAdDetector_exports, {
    createTsPtsAdDetector: () => createTsPtsAdDetector,
    extractTsFirstPts: () => extractTsFirstPts,
    unwrapInitPtsToRawSec: () => unwrapInitPtsToRawSec
  });
  var TS_PACKET_SIZE = 188;
  var TS_SYNC_BYTE = 71;
  var TS_MAX_SYNC_SCAN = 16384;
  var TS_MAX_PARSE_BYTES = 131072;
  var TS_PTS_CLOCK = 9e4;
  var TS_PTS_WRAP_TICKS = 8589934592;
  var TS_PTS_WRAP_SEC = TS_PTS_WRAP_TICKS / TS_PTS_CLOCK;
  var MIN_MAIN_TIME_SEC = 25;
  var MIN_MAIN_PTS_SEC = 20;
  var AD_ENTRY_MAX_PTS_SEC = 15;
  var SEEK_AD_MAX_PTS_SEC = 48;
  var MIN_PTS_DROP_SEC = 20;
  var MAX_AD_DURATION_SEC = 55;
  var MAX_AD_SEGMENTS = 20;
  var RESUME_BACK_TOLERANCE_SEC = 3.5;
  var RESUME_FWD_TOLERANCE_SEC = 18;
  var CONTINUITY_TOLERANCE_SEC = 3.5;
  var MIN_RANGE_DURATION_SEC = 0.5;
  var SKIP_EPSILON_SEC = 0.06;
  var SKIP_RETRY_EPSILON_SEC = 0.5;
  var PRE_BOUNDARY_LOOKAHEAD_SEC = 2;
  var PRE_BOUNDARY_LEAD_SEC = 0.03;
  var LOOP_WINDOW_MS = 1500;
  var LOOP_COOLDOWN_MS = 5e3;
  function findTsSyncOffset(bytes) {
    const limit = Math.min(bytes.length - TS_PACKET_SIZE * 2 - 1, TS_MAX_SYNC_SCAN);
    for (let o = 0; o <= limit; o++) {
      if (bytes[o] === TS_SYNC_BYTE && bytes[o + TS_PACKET_SIZE] === TS_SYNC_BYTE && bytes[o + TS_PACKET_SIZE * 2] === TS_SYNC_BYTE) {
        return o;
      }
    }
    return -1;
  }
  function extractTsFirstPts(payload) {
    if (!(payload instanceof ArrayBuffer) || payload.byteLength < TS_PACKET_SIZE * 3) {
      return null;
    }
    const sliceLen = Math.min(payload.byteLength, TS_MAX_PARSE_BYTES);
    const bytes = new Uint8Array(payload, 0, sliceLen);
    const tsOff = findTsSyncOffset(bytes);
    if (tsOff < 0) return null;
    const pmtPids = [];
    const videoPids = [];
    const audioPids = [];
    let firstVideoPts = null;
    let firstAudioPts = null;
    let firstPcr = null;
    for (let off = tsOff; off + TS_PACKET_SIZE <= bytes.length; off += TS_PACKET_SIZE) {
      if (bytes[off] !== TS_SYNC_BYTE) break;
      const pktEnd = off + TS_PACKET_SIZE;
      const pusi = (bytes[off + 1] & 64) !== 0;
      const pid = (bytes[off + 1] & 31) << 8 | bytes[off + 2];
      const afc = bytes[off + 3] >> 4 & 3;
      if ((afc === 2 || afc === 3) && firstPcr === null) {
        const afLen = bytes[off + 4];
        if (afLen >= 7 && off + 12 <= bytes.length && (bytes[off + 5] & 16) !== 0) {
          const p = off + 6;
          const pcrBase = bytes[p] * 33554432 + bytes[p + 1] * 131072 + bytes[p + 2] * 512 + bytes[p + 3] * 2 + (bytes[p + 4] >> 7 & 1);
          firstPcr = pcrBase / TS_PTS_CLOCK;
        }
      }
      if (afc === 2 || afc === 0) continue;
      let pos = off + 4;
      if (afc === 3) {
        const afLen = bytes[off + 4];
        pos = off + 5 + afLen;
      }
      if (pos >= pktEnd) continue;
      if (pid === 0 && pusi && pos + 12 < pktEnd) {
        const ptr = bytes[pos];
        const t = pos + 1 + ptr;
        if (t + 8 < pktEnd && bytes[t] === 0) {
          const secLen = (bytes[t + 1] & 15) << 8 | bytes[t + 2];
          const end = Math.min(pktEnd, t + 3 + secLen - 4);
          for (let i = t + 8; i + 4 <= end; i += 4) {
            const progNum = bytes[i] << 8 | bytes[i + 1];
            const pmtPid = (bytes[i + 2] & 31) << 8 | bytes[i + 3];
            if (progNum !== 0 && pmtPids.indexOf(pmtPid) === -1) {
              pmtPids.push(pmtPid);
            }
          }
        }
        continue;
      }
      if (pmtPids.indexOf(pid) !== -1 && pusi && pos + 14 < pktEnd) {
        const ptr = bytes[pos];
        const t = pos + 1 + ptr;
        if (t + 12 < pktEnd && bytes[t] === 2) {
          const secLen = (bytes[t + 1] & 15) << 8 | bytes[t + 2];
          const progInfoLen = (bytes[t + 10] & 15) << 8 | bytes[t + 11];
          const end = Math.min(pktEnd, t + 3 + secLen - 4);
          let i = t + 12 + progInfoLen;
          while (i + 5 <= end) {
            const st = bytes[i];
            const elemPid = (bytes[i + 1] & 31) << 8 | bytes[i + 2];
            const esInfoLen = (bytes[i + 3] & 15) << 8 | bytes[i + 4];
            if (st === 27 || st === 36 || st === 2) {
              if (videoPids.indexOf(elemPid) === -1) videoPids.push(elemPid);
            } else if (st === 15 || st === 17 || st === 3 || st === 4 || st === 129) {
              if (audioPids.indexOf(elemPid) === -1) audioPids.push(elemPid);
            }
            i += 5 + esInfoLen;
          }
        }
        continue;
      }
      if (pusi && pos + 14 <= pktEnd && bytes[pos] === 0 && bytes[pos + 1] === 0 && bytes[pos + 2] === 1) {
        const streamId = bytes[pos + 3];
        const isVideo = streamId >= 224 && streamId <= 239 || videoPids.indexOf(pid) !== -1;
        const isAudio = streamId >= 192 && streamId <= 223 || audioPids.indexOf(pid) !== -1;
        const ptsDtsFlags = bytes[pos + 7] >> 6 & 3;
        if ((ptsDtsFlags === 2 || ptsDtsFlags === 3) && (isVideo || isAudio)) {
          const p = pos + 9;
          if ((bytes[p] & 1) === 1 && (bytes[p + 2] & 1) === 1 && (bytes[p + 4] & 1) === 1) {
            const pts33 = (bytes[p] >> 1 & 7) * 1073741824 + bytes[p + 1] * 4194304 + (bytes[p + 2] >> 1 & 127) * 32768 + bytes[p + 3] * 128 + (bytes[p + 4] >> 1 & 127);
            const sec = pts33 / TS_PTS_CLOCK;
            if (isVideo && firstVideoPts === null) firstVideoPts = sec;
            if (isAudio && firstAudioPts === null) firstAudioPts = sec;
          }
        }
      }
      if (firstVideoPts !== null) break;
    }
    return firstVideoPts !== null ? firstVideoPts : firstAudioPts !== null ? firstAudioPts : firstPcr;
  }
  function unwrapInitPtsToRawSec(initPTS, fragStartSec, timescale) {
    if (timescale !== TS_PTS_CLOCK || !Number.isFinite(initPTS) || !Number.isFinite(fragStartSec) || fragStartSec < 0) {
      return null;
    }
    const shifted = initPTS + Math.round(fragStartSec * TS_PTS_CLOCK);
    const rawTicks = (shifted % TS_PTS_WRAP_TICKS + TS_PTS_WRAP_TICKS) % TS_PTS_WRAP_TICKS;
    return rawTicks / TS_PTS_CLOCK;
  }
  function createTsPtsAdDetector(options) {
    const { video, getHls, isInitialSeekPending } = options;
    const levels = /* @__PURE__ */ new Map();
    const skipAttempts = /* @__PURE__ */ new Map();
    let destroyed = false;
    let lastSafeTime = -1;
    let isInternalSkip = false;
    let internalSkipTimer = null;
    let clearInternalSeekListener = null;
    let boundaryTimer = null;
    const getOrCreateLevelState = (level) => {
      let state = levels.get(level);
      if (!state) {
        state = {
          frags: /* @__PURE__ */ new Map(),
          initPtsByCc: /* @__PURE__ */ new Map(),
          tsCcs: /* @__PURE__ */ new Set(),
          mainOffset: null,
          confirmed: []
        };
        levels.set(level, state);
      }
      return state;
    };
    const getLevelDetails = (level) => {
      var _a, _b;
      const hls = getHls();
      return hls && Array.isArray(hls.levels) ? (_b = (_a = hls.levels[level]) == null ? void 0 : _a.details) != null ? _b : null : null;
    };
    const findPlaylistFragment = (details, sn) => {
      if (!details || !Array.isArray(details.fragments)) return null;
      const frags = details.fragments;
      const startSN = typeof details.startSN === "number" ? details.startSN : 0;
      const idx = sn - startSN;
      if (idx >= 0 && idx < frags.length && frags[idx] && frags[idx].sn === sn) {
        return frags[idx];
      }
      for (let i = 0; i < frags.length; i++) {
        if (frags[i] && frags[i].sn === sn) return frags[i];
      }
      return null;
    };
    const getEntryOrSameCcEstimate = (levelState, level, sn) => {
      const exact = levelState.frags.get(sn);
      if (exact) return exact;
      if (levelState.initPtsByCc.size === 0) {
        return null;
      }
      const details = getLevelDetails(level);
      const pf = findPlaylistFragment(details, sn);
      if (!pf) return null;
      const cc = typeof pf.cc === "number" ? pf.cc : 0;
      if (levelState.tsCcs.has(cc)) {
        return null;
      }
      const anchor = levelState.initPtsByCc.get(cc);
      if (!anchor) return null;
      const start = Number(pf.start);
      const duration = Number(pf.duration);
      if (!Number.isFinite(start) || start < 0 || !Number.isFinite(duration) || duration <= 0) {
        return null;
      }
      return {
        sn,
        level,
        cc,
        start,
        duration,
        rawPts: anchor.rawPts + (start - anchor.start),
        source: "initPts"
      };
    };
    const isSnInConfirmedRange = (levelState, sn) => {
      for (let i = 0; i < levelState.confirmed.length; i++) {
        const r = levelState.confirmed[i];
        if (sn >= r.startSn && sn <= r.endSn) return true;
      }
      return false;
    };
    const updateMainOffsetFromPair = (levelState, a, b) => {
      if (b.sn !== a.sn + 1) return;
      if (b.start < MIN_MAIN_TIME_SEC || b.rawPts < MIN_MAIN_PTS_SEC) return;
      if (a.rawPts >= TS_PTS_WRAP_SEC - 100 || b.rawPts >= TS_PTS_WRAP_SEC - 100) return;
      if (isSnInConfirmedRange(levelState, a.sn) || isSnInConfirmedRange(levelState, b.sn)) {
        return;
      }
      const ptsDelta = b.rawPts - a.rawPts;
      if (Math.abs(ptsDelta - a.duration) > CONTINUITY_TOLERANCE_SEC) return;
      const candidateOffset = b.rawPts - b.start;
      if (levelState.mainOffset !== null) {
        if (b.rawPts <= SEEK_AD_MAX_PTS_SEC && Math.abs(candidateOffset - levelState.mainOffset) > 60) {
          return;
        }
      } else if (b.start >= 60 && b.rawPts <= SEEK_AD_MAX_PTS_SEC && b.rawPts < b.start - 30) {
        return;
      }
      levelState.mainOffset = candidateOffset;
    };
    const upsertConfirmedRange = (levelState, next) => {
      for (let i = 0; i < levelState.confirmed.length; i++) {
        const cur = levelState.confirmed[i];
        if (cur.level === next.level && (cur.resumeSn === next.resumeSn || next.startSn <= cur.endSn + 1 && next.endSn >= cur.startSn - 1)) {
          const mergedStartSn = Math.min(cur.startSn, next.startSn);
          const mergedEndSn = Math.max(cur.endSn, next.endSn);
          const mergedResumeSn = Math.max(cur.resumeSn, next.resumeSn);
          const mergedStartTime = Math.min(cur.startTime, next.startTime);
          const mergedEndTime = Math.max(cur.endTime, next.endTime);
          const changed = mergedStartSn !== cur.startSn || mergedEndSn !== cur.endSn || mergedResumeSn !== cur.resumeSn || mergedStartTime !== cur.startTime || mergedEndTime !== cur.endTime;
          cur.startSn = mergedStartSn;
          cur.endSn = mergedEndSn;
          cur.resumeSn = mergedResumeSn;
          cur.startTime = mergedStartTime;
          cur.endTime = mergedEndTime;
          return changed;
        }
      }
      levelState.confirmed.push(next);
      levelState.confirmed.sort((a, b) => a.startTime - b.startTime);
      return true;
    };
    const tryDetectEndingAt = (levelState, level, postSn) => {
      const postAd = getEntryOrSameCcEstimate(levelState, level, postSn);
      if (!postAd) return false;
      if (postAd.rawPts < MIN_MAIN_PTS_SEC || postAd.rawPts >= TS_PTS_WRAP_SEC - 100) {
        return false;
      }
      let startSn = -1;
      const endSn = postSn - 1;
      let segCount = 0;
      let totalDur = 0;
      for (let k = postSn - 1; k >= Math.max(0, postSn - MAX_AD_SEGMENTS); k--) {
        const seg = getEntryOrSameCcEstimate(levelState, level, k);
        if (!seg) break;
        if (seg.start < MIN_MAIN_TIME_SEC) break;
        if (seg.rawPts > SEEK_AD_MAX_PTS_SEC) break;
        if (postAd.rawPts - seg.rawPts < MIN_PTS_DROP_SEC) break;
        totalDur += seg.duration;
        if (totalDur > MAX_AD_DURATION_SEC) {
          return false;
        }
        startSn = k;
        segCount++;
      }
      if (segCount < 1 || totalDur <= 0 || totalDur > MAX_AD_DURATION_SEC) {
        return false;
      }
      const firstAd = getEntryOrSameCcEstimate(levelState, level, startSn);
      if (!firstAd) return false;
      const preAd = startSn > 0 ? getEntryOrSameCcEstimate(levelState, level, startSn - 1) : null;
      if (preAd) {
        if (preAd.start < MIN_MAIN_TIME_SEC || preAd.rawPts < MIN_MAIN_PTS_SEC || preAd.rawPts >= TS_PTS_WRAP_SEC - 100) {
          return false;
        }
        if (firstAd.rawPts > AD_ENTRY_MAX_PTS_SEC || preAd.rawPts - firstAd.rawPts < MIN_PTS_DROP_SEC) {
          return false;
        }
        const preAdEndPts = preAd.rawPts + preAd.duration;
        if (postAd.rawPts < preAdEndPts - RESUME_BACK_TOLERANCE_SEC || postAd.rawPts > preAdEndPts + RESUME_FWD_TOLERANCE_SEC) {
          return false;
        }
        return upsertConfirmedRange(levelState, {
          level,
          startSn,
          endSn,
          resumeSn: postSn,
          startTime: firstAd.start,
          endTime: postAd.start
        });
      }
      const adStartsLow = firstAd.rawPts <= AD_ENTRY_MAX_PTS_SEC || firstAd.rawPts <= SEEK_AD_MAX_PTS_SEC && firstAd.rawPts < firstAd.start - 30;
      if (!adStartsLow) return false;
      const postOffset = postAd.rawPts - postAd.start;
      let postConfirmed = false;
      if (levelState.mainOffset !== null) {
        if (postOffset <= levelState.mainOffset + 15 && postOffset >= levelState.mainOffset - 180) {
          postConfirmed = true;
        }
      } else if (postAd.start >= 45 && postAd.rawPts >= Math.max(
        MIN_MAIN_PTS_SEC,
        postAd.start - Math.min(300, Math.max(60, postAd.start * 0.35))
      ) && postAd.rawPts <= postAd.start + 60) {
        const postNext = getEntryOrSameCcEstimate(levelState, level, postSn + 1);
        if (postNext && Math.abs(postNext.rawPts - postAd.rawPts - postAd.duration) <= CONTINUITY_TOLERANCE_SEC) {
          postConfirmed = true;
        }
      }
      if (!postConfirmed) return false;
      return upsertConfirmedRange(levelState, {
        level,
        startSn,
        endSn,
        resumeSn: postSn,
        startTime: firstAd.start,
        endTime: postAd.start
      });
    };
    const recordFragPts = (entry) => {
      if (destroyed) return;
      const hls = getHls();
      const details = getLevelDetails(entry.level);
      if (details && details.live === true) return;
      const levelState = getOrCreateLevelState(entry.level);
      const prevExisting = levelState.frags.get(entry.sn);
      if (prevExisting && prevExisting.source === "ts" && entry.source === "initPts") {
        return;
      }
      if (entry.source === "ts") {
        levelState.tsCcs.add(entry.cc);
      }
      if (entry.source === "initPts" && !levelState.initPtsByCc.has(entry.cc)) {
        levelState.initPtsByCc.set(entry.cc, entry);
      }
      levelState.frags.set(entry.sn, entry);
      const prevNeighbor = getEntryOrSameCcEstimate(levelState, entry.level, entry.sn - 1);
      if (prevNeighbor) {
        updateMainOffsetFromPair(levelState, prevNeighbor, entry);
      }
      const nextNeighbor = getEntryOrSameCcEstimate(levelState, entry.level, entry.sn + 1);
      if (nextNeighbor) {
        updateMainOffsetFromPair(levelState, entry, nextNeighbor);
      }
      let detectedNew = false;
      if (tryDetectEndingAt(levelState, entry.level, entry.sn)) {
        detectedNew = true;
      }
      if (entry.sn > 0 && tryDetectEndingAt(levelState, entry.level, entry.sn - 1)) {
        detectedNew = true;
      }
      for (let candPostSn = entry.sn + 1; candPostSn <= entry.sn + MAX_AD_SEGMENTS + 1; candPostSn++) {
        if (tryDetectEndingAt(levelState, entry.level, candPostSn)) {
          detectedNew = true;
        }
      }
      if (detectedNew && hls) {
        checkAndSkip("detected");
      }
    };
    const clearBoundaryTimer = () => {
      if (boundaryTimer !== null) {
        clearTimeout(boundaryTimer);
        boundaryTimer = null;
      }
    };
    const clearInternalSkipTimer = () => {
      if (clearInternalSeekListener !== null) {
        clearInternalSeekListener();
        clearInternalSeekListener = null;
      }
      if (internalSkipTimer !== null) {
        clearTimeout(internalSkipTimer);
        internalSkipTimer = null;
      }
    };
    const resolveLiveBounds = (range) => {
      const details = getLevelDetails(range.level);
      const startFrag = findPlaylistFragment(details, range.startSn);
      const resumeFrag = findPlaylistFragment(details, range.resumeSn);
      const start = startFrag && Number.isFinite(startFrag.startPTS) ? Number(startFrag.startPTS) : startFrag && Number.isFinite(startFrag.start) ? Number(startFrag.start) : range.startTime;
      const end = resumeFrag && Number.isFinite(resumeFrag.startPTS) ? Number(resumeFrag.startPTS) : resumeFrag && Number.isFinite(resumeFrag.start) ? Number(resumeFrag.start) : range.endTime;
      if (!Number.isFinite(start) || !Number.isFinite(end) || end - start < MIN_RANGE_DURATION_SEC) {
        return null;
      }
      return { start, end };
    };
    const getActiveRangesSorted = () => {
      const out = [];
      const hls = getHls();
      const currentLevel = hls && typeof hls.currentLevel === "number" && hls.currentLevel >= 0 ? hls.currentLevel : null;
      levels.forEach((state, lvl) => {
        if (currentLevel !== null && levels.size > 1 && lvl !== currentLevel) {
          return;
        }
        for (let i = 0; i < state.confirmed.length; i++) {
          const range = state.confirmed[i];
          const bounds = resolveLiveBounds(range);
          if (bounds) {
            out.push({ range, bounds });
          }
        }
      });
      out.sort((a, b) => a.bounds.start - b.bounds.start);
      return out;
    };
    const applyProgrammaticSeek = (targetSec) => {
      clearInternalSkipTimer();
      isInternalSkip = true;
      lastSafeTime = targetSec;
      try {
        video.currentTime = targetSec;
      } catch (e) {
        isInternalSkip = false;
        return;
      }
      const done = () => {
        clearInternalSkipTimer();
        isInternalSkip = false;
        checkAndSkip("timeupdate");
      };
      clearInternalSeekListener = () => {
        video.removeEventListener("seeked", done);
      };
      video.addEventListener("seeked", done, { once: true });
      internalSkipTimer = setTimeout(() => {
        clearInternalSkipTimer();
        isInternalSkip = false;
      }, 300);
    };
    function checkAndSkip(trigger) {
      clearBoundaryTimer();
      if (destroyed) return;
      if (trigger === "seek" && isInternalSkip) return;
      if (isInitialSeekPending == null ? void 0 : isInitialSeekPending()) return;
      if (video.readyState < 1 || !Number.isFinite(video.currentTime)) return;
      const now = video.currentTime;
      const active = getActiveRangesSorted();
      if (active.length === 0) {
        if (!video.seeking) {
          lastSafeTime = now;
        }
        return;
      }
      for (let i = 0; i < active.length; i++) {
        const { range, bounds } = active[i];
        if (now >= bounds.start - 0.05 && now < bounds.end - 0.25) {
          if (trigger === "seek" && lastSafeTime >= bounds.end - 0.5) {
            const intoAd = Math.max(0.5, bounds.end - now);
            const rewindTarget = Math.max(
              0,
              Math.min(bounds.start - 0.5, bounds.start - intoAd)
            );
            if (rewindTarget < now - 0.1) {
              applyProgrammaticSeek(rewindTarget);
            }
            return;
          }
          const key = `${range.level}:${range.startSn}:${range.resumeSn}`;
          const nowMs = Date.now();
          let rec = skipAttempts.get(key);
          if (rec && nowMs < rec.suppressedUntilMs) {
            return;
          }
          if (!rec || nowMs - rec.lastAtMs > LOOP_WINDOW_MS) {
            rec = { count: 0, firstAtMs: nowMs, lastAtMs: nowMs, suppressedUntilMs: 0 };
          }
          rec.count++;
          rec.lastAtMs = nowMs;
          if (rec.count > 2) {
            rec.suppressedUntilMs = nowMs + LOOP_COOLDOWN_MS;
            skipAttempts.set(key, rec);
            return;
          }
          skipAttempts.set(key, rec);
          const eps = rec.count === 1 ? SKIP_EPSILON_SEC : SKIP_RETRY_EPSILON_SEC;
          let target = bounds.end + eps;
          const dur = video.duration;
          if (Number.isFinite(dur) && dur > 0) {
            target = Math.min(target, Math.max(0, dur - 0.1));
          }
          if (target > now + 0.15) {
            applyProgrammaticSeek(target);
          }
          return;
        }
      }
      if (!video.seeking) {
        lastSafeTime = now;
      }
      if (!video.paused && !video.seeking && video.readyState >= 2) {
        let nearestStart = Infinity;
        for (let i = 0; i < active.length; i++) {
          const start = active[i].bounds.start;
          if (start > now && start - now <= PRE_BOUNDARY_LOOKAHEAD_SEC && start < nearestStart) {
            nearestStart = start;
          }
        }
        if (nearestStart < Infinity) {
          const rate = video.playbackRate > 0 && Number.isFinite(video.playbackRate) ? video.playbackRate : 1;
          const delayMs = Math.max(
            12,
            Math.floor((nearestStart - now - PRE_BOUNDARY_LEAD_SEC) / rate * 1e3)
          );
          boundaryTimer = setTimeout(() => {
            boundaryTimer = null;
            checkAndSkip("timer");
          }, delayMs);
        }
      }
    }
    return {
      onFragPayload(frag, payload) {
        var _a;
        if (destroyed || !frag) return;
        if (frag.type && frag.type !== "main") return;
        const sn = frag.sn;
        const level = typeof frag.level === "number" ? frag.level : 0;
        const cc = typeof frag.cc === "number" ? frag.cc : 0;
        const start = Number(frag.start);
        const duration = Number(frag.duration);
        if (typeof sn !== "number" || !Number.isFinite(sn) || sn < 0 || !Number.isFinite(start) || start < 0 || !Number.isFinite(duration) || duration <= 0) {
          return;
        }
        const existing = (_a = levels.get(level)) == null ? void 0 : _a.frags.get(sn);
        if (existing && existing.source === "ts") return;
        const rawPts = extractTsFirstPts(payload);
        if (rawPts === null || !Number.isFinite(rawPts)) return;
        recordFragPts({
          sn,
          level,
          cc,
          start,
          duration,
          rawPts,
          source: "ts"
        });
      },
      onInitPtsFound(frag, initPTS, timescale) {
        var _a;
        if (destroyed || !frag) return;
        if (frag.type && frag.type !== "main") return;
        const sn = frag.sn;
        const level = typeof frag.level === "number" ? frag.level : 0;
        const cc = typeof frag.cc === "number" ? frag.cc : 0;
        const start = Number(frag.start);
        const duration = Number(frag.duration);
        if (typeof sn !== "number" || !Number.isFinite(sn) || sn < 0 || !Number.isFinite(start) || start < 0 || !Number.isFinite(duration) || duration <= 0) {
          return;
        }
        const existing = (_a = levels.get(level)) == null ? void 0 : _a.frags.get(sn);
        if (existing && existing.source === "ts") return;
        const rawPts = unwrapInitPtsToRawSec(initPTS, start, timescale);
        if (rawPts === null || !Number.isFinite(rawPts)) return;
        recordFragPts({
          sn,
          level,
          cc,
          start,
          duration,
          rawPts,
          source: "initPts"
        });
      },
      onFragBuffered() {
        checkAndSkip("detected");
      },
      onTimeUpdate() {
        checkAndSkip("timeupdate");
      },
      onSeek() {
        checkAndSkip("seek");
      },
      onPlaybackStateChange() {
        checkAndSkip("timeupdate");
      },
      getConfirmedRanges() {
        const out = [];
        levels.forEach((state) => {
          for (let i = 0; i < state.confirmed.length; i++) {
            out.push(Object.assign({}, state.confirmed[i]));
          }
        });
        out.sort((a, b) => a.startTime - b.startTime);
        return out;
      },
      reset() {
        clearBoundaryTimer();
        clearInternalSkipTimer();
        isInternalSkip = false;
        lastSafeTime = -1;
        levels.clear();
        skipAttempts.clear();
      },
      destroy() {
        if (destroyed) return;
        destroyed = true;
        this.reset();
      }
    };
  }
  return __toCommonJS(TsPtsAdDetector_exports);
})();
