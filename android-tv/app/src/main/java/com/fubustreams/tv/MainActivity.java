package com.fubustreams.tv;

import android.app.Activity;
import android.content.Intent;
import android.graphics.Color;
import android.net.Uri;
import android.os.Bundle;
import android.os.Message;
import android.view.Gravity;
import android.view.KeyEvent;
import android.view.View;
import android.view.WindowManager;
import android.webkit.CookieManager;
import android.webkit.WebChromeClient;
import android.webkit.WebResourceRequest;
import android.webkit.WebResourceResponse;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;
import android.widget.FrameLayout;
import android.widget.ProgressBar;
import java.io.ByteArrayInputStream;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

public class MainActivity extends Activity {
  private static final String APP_URL = "https://fubustreams.duckdns.org/";
  private static final String TV_UA =
    "Mozilla/5.0 (Linux; Android 13; GoogleTV; FubustreamsTV/23.3) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

  private static final Set<String> AD_HOSTS = new HashSet<>(Arrays.asList(
    "doubleclick.net", "googlesyndication.com", "googleadservices.com", "googletagmanager.com",
    "googletagservices.com", "adservice.google.com", "pagead2.googlesyndication.com",
    "popads.net", "popcash.net", "propellerads.com", "monetag.com", "adsterra.com",
    "adsco.re", "hilltopads.net", "exoclick.com", "juicyads.com", "trafficjunky.net",
    "profitableratecpmnetwork.com", "highperformanceformat.com", "onclickalgo.com",
    "onclkds.com", "acscdn.com", "aclib.net", "a-ads.com", "ad-maven.com", "admaven.com",
    "bidvertiser.com", "clickadu.com", "cpmstar.com", "mgid.com", "revcontent.com",
    "taboola.com", "outbrain.com", "pubmatic.com", "criteo.com", "openx.net",
    "rubiconproject.com", "appnexus.com", "adnxs.com", "casalemedia.com", "amazon-adsystem.com",
    "histats.com", "whos.amung.us", "clarity.ms", "mc.yandex.ru", "yandex.ru",
    "llvpn.com", "livenswhacked.com", "cogwayskerb.com", "stake.com", "1xbet.com",
    "melbet.com", "bet365.com", "bovada.lv", "pushwoosh.com", "onesignal.com",
    "tsyndicate.com", "realsrv.com", "syndication.realsrv.com", "magsrv.com",
    "betterbanner.org", "adserver.juicyads.com", "tpc.googlesyndication.com",
    "jads.co", "ero-advertising.com", "trafficstars.com", "clickaine.com", "adtng.com",
    "adxpansion.com", "puhtml.com", "pussl3.com", "wpadmngr.com", "bidgear.com",
    "ezoic.net", "mediavine.com", "adthrive.com", "sharethrough.com", "33across.com",
    "indexexchange.com", "adskeeper.co.uk", "outbrainimg.com", "mgid.com", "dtscout.com",
    "alwingulla.com", "glimtors.net", "ouphouch.com", "doodstream.com", "mixdrop.co",
    "boun.ec", "cloudfront-ads.com", "adtrue.com", "popmyads.com", "propu.sh"
  ));

  private WebView webView;
  private FrameLayout rootLayout;
  private ProgressBar loadingSpinner;
  private View customView;
  private WebChromeClient.CustomViewCallback customViewCallback;
  private WebChromeClient chromeClient;

  private static boolean isBlockedAdRequest(Uri uri) {
    if (uri == null) return false;
    String host = uri.getHost();
    if (host == null) return false;
    String h = host.toLowerCase(Locale.US);
    if (h.equals("fubustreams.duckdns.org") || h.endsWith("fubustreams.workers.dev")) return false;

    String full = uri.toString().toLowerCase(Locale.US);
    // Never block actual HLS/DASH media playlists, segments, or app CDN assets
    if (full.contains(".m3u8") || full.contains(".mpd") || full.contains(".ts?") || full.endsWith(".ts") || full.contains(".m4s")) {
      return false;
    }

    for (String ad : AD_HOSTS) {
      if (h.equals(ad) || h.endsWith("." + ad)) return true;
    }

    String path = uri.getPath() != null ? uri.getPath().toLowerCase(Locale.US) : "";
    if (path.contains("popunder") || path.contains("popads") || path.contains("aclib")
      || path.contains("adserver") || path.contains("lolo_") || path.endsWith("/ads.js")
      || path.endsWith("/ad.js") || path.contains("monetag") || path.contains("pagead")) {
      return true;
    }
    return false;
  }

  private static WebResourceResponse emptyBlockedResponse() {
    return new WebResourceResponse("text/plain", "utf-8", new ByteArrayInputStream(new byte[0]));
  }

  @Override
  protected void onCreate(Bundle savedInstanceState) {
    super.onCreate(savedInstanceState);
    getWindow().addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);

    rootLayout = new FrameLayout(this);
    rootLayout.setBackgroundColor(Color.parseColor("#0f0f10"));
    setContentView(rootLayout);

    webView = new WebView(this);
    webView.setBackgroundColor(Color.parseColor("#0f0f10"));
    webView.setFocusable(true);
    webView.setFocusableInTouchMode(true);
    rootLayout.addView(webView, new FrameLayout.LayoutParams(
      FrameLayout.LayoutParams.MATCH_PARENT,
      FrameLayout.LayoutParams.MATCH_PARENT
    ));

    loadingSpinner = new ProgressBar(this);
    loadingSpinner.setIndeterminate(true);
    FrameLayout.LayoutParams spParams = new FrameLayout.LayoutParams(
      FrameLayout.LayoutParams.WRAP_CONTENT,
      FrameLayout.LayoutParams.WRAP_CONTENT,
      Gravity.CENTER
    );
    rootLayout.addView(loadingSpinner, spParams);

    CookieManager cm = CookieManager.getInstance();
    cm.setAcceptCookie(true);
    cm.setAcceptThirdPartyCookies(webView, true);

    WebSettings ws = webView.getSettings();
    ws.setJavaScriptEnabled(true);
    ws.setDomStorageEnabled(true);
    ws.setDatabaseEnabled(true);
    ws.setMediaPlaybackRequiresUserGesture(false);
    ws.setMixedContentMode(WebSettings.MIXED_CONTENT_ALWAYS_ALLOW);
    ws.setUseWideViewPort(true);
    ws.setLoadWithOverviewMode(true);
    ws.setSupportZoom(false);
    ws.setBuiltInZoomControls(false);
    ws.setSupportMultipleWindows(true);
    ws.setJavaScriptCanOpenWindowsAutomatically(false);
    ws.setUserAgentString(TV_UA);

    webView.setWebViewClient(new WebViewClient() {
      @Override
      public WebResourceResponse shouldInterceptRequest(WebView view, WebResourceRequest request) {
        if (request != null && isBlockedAdRequest(request.getUrl())) {
          return emptyBlockedResponse();
        }
        return super.shouldInterceptRequest(view, request);
      }

      @Override
      public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
        String host = request.getUrl() != null ? request.getUrl().getHost() : "";
        if (host != null && (host.equals("fubustreams.duckdns.org") || host.endsWith("fubustreams.workers.dev") || host.equals("localhost"))) {
          return false;
        }
        // Block unwanted popup / top-level ad redirects inside TV WebView
        return true;
      }

      @Override
      public void onPageFinished(WebView view, String url) {
        if (loadingSpinner != null) loadingSpinner.setVisibility(View.GONE);
        CookieManager.getInstance().flush();
        view.requestFocus();
      }
    });

    chromeClient = new WebChromeClient() {
      @Override
      public boolean onCreateWindow(WebView view, boolean isDialog, boolean isUserGesture, Message resultMsg) {
        // Hard-block all window.open() and target="_blank" popup windows at the WebView engine level
        return false;
      }

      @Override
      public void onShowCustomView(View view, CustomViewCallback callback) {
        if (customView != null) {
          onHideCustomView();
          return;
        }
        customView = view;
        customViewCallback = callback;
        webView.setVisibility(View.GONE);
        rootLayout.addView(customView, new FrameLayout.LayoutParams(
          FrameLayout.LayoutParams.MATCH_PARENT,
          FrameLayout.LayoutParams.MATCH_PARENT
        ));
        enterImmersiveMode();
      }

      @Override
      public void onHideCustomView() {
        if (customView == null) return;
        rootLayout.removeView(customView);
        customView = null;
        if (customViewCallback != null) {
          customViewCallback.onCustomViewHidden();
          customViewCallback = null;
        }
        webView.setVisibility(View.VISIBLE);
        enterImmersiveMode();
      }
    };
    webView.setWebChromeClient(chromeClient);

    enterImmersiveMode();
    String launchUrl = APP_URL;
    Intent intent = getIntent();
    if (intent != null && intent.getData() != null) {
      String host = intent.getData().getHost();
      if (host != null && (host.equals("fubustreams.duckdns.org") || host.endsWith("fubustreams.workers.dev"))) {
        launchUrl = intent.getData().toString();
      }
    }
    webView.loadUrl(launchUrl);
    webView.requestFocus();
  }

  private void evalJs(String js) {
    if (webView != null) {
      webView.evaluateJavascript(js, null);
    }
  }

  private void enterImmersiveMode() {
    getWindow().getDecorView().setSystemUiVisibility(
      View.SYSTEM_UI_FLAG_LAYOUT_STABLE
      | View.SYSTEM_UI_FLAG_LAYOUT_HIDE_NAVIGATION
      | View.SYSTEM_UI_FLAG_LAYOUT_FULLSCREEN
      | View.SYSTEM_UI_FLAG_HIDE_NAVIGATION
      | View.SYSTEM_UI_FLAG_FULLSCREEN
      | View.SYSTEM_UI_FLAG_IMMERSIVE_STICKY
    );
  }

  @Override
  public void onWindowFocusChanged(boolean hasFocus) {
    super.onWindowFocusChanged(hasFocus);
    if (hasFocus) enterImmersiveMode();
  }

  @Override
  public boolean onKeyDown(int keyCode, KeyEvent event) {
    if (keyCode == KeyEvent.KEYCODE_BACK) {
      if (customView != null && chromeClient != null) {
        chromeClient.onHideCustomView();
        return true;
      }
      if (webView != null && webView.canGoBack()) {
        webView.goBack();
        return true;
      }
    } else if (keyCode == KeyEvent.KEYCODE_CHANNEL_UP) {
      evalJs("window.nextChannel && window.nextChannel();");
      return true;
    } else if (keyCode == KeyEvent.KEYCODE_CHANNEL_DOWN) {
      evalJs("window.prevChannel && window.prevChannel();");
      return true;
    } else if (keyCode == KeyEvent.KEYCODE_MEDIA_PLAY_PAUSE) {
      evalJs("(function(){var v=document.getElementById('hlsVideoPlayer');if(v&&!v.classList.contains('hidden')){v.paused?v.play():v.pause();}})();");
      return true;
    } else if (keyCode == KeyEvent.KEYCODE_MEDIA_PLAY) {
      evalJs("(function(){var v=document.getElementById('hlsVideoPlayer');if(v&&!v.classList.contains('hidden'))v.play();})();");
      return true;
    } else if (keyCode == KeyEvent.KEYCODE_MEDIA_PAUSE) {
      evalJs("(function(){var v=document.getElementById('hlsVideoPlayer');if(v&&!v.classList.contains('hidden'))v.pause();})();");
      return true;
    } else if (keyCode == KeyEvent.KEYCODE_MENU || keyCode == KeyEvent.KEYCODE_GUIDE) {
      evalJs("window.toggleMiniGuide && window.toggleMiniGuide();");
      return true;
    } else if (keyCode == KeyEvent.KEYCODE_INFO) {
      evalJs("window.toggleStatsHud && window.toggleStatsHud();");
      return true;
    }
    return super.onKeyDown(keyCode, event);
  }

  @Override
  protected void onDestroy() {
    CookieManager.getInstance().flush();
    if (webView != null) {
      webView.destroy();
    }
    super.onDestroy();
  }
}
