(function (global) {
  'use strict';

  function isNativeWrapper() {
    return Boolean(global.FubuAndroidTV && typeof global.FubuAndroidTV === 'object');
  }

  function playNativeIfAvailable(hlsUrl, title, meta) {
    if (!hlsUrl || typeof hlsUrl !== 'string') return false;
    const bridge = global.FubuAndroidTV;
    if (!bridge || typeof bridge.playHls !== 'function') {
      return false;
    }

    try {
      const safeUrl = hlsUrl.trim();
      if (!safeUrl) return false;
      const safeTitle = String(title || 'Fubustreams').trim();
      const safeMeta = JSON.stringify(meta && typeof meta === 'object' ? meta : {});
      bridge.playHls(safeUrl, safeTitle, safeMeta);
      return true;
    } catch (_) {
      return false;
    }
  }

  global.FubuTvBridge = {
    isNativeWrapper,
    playNativeIfAvailable
  };
})(typeof window !== 'undefined' ? window : globalThis);
