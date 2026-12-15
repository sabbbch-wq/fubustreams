package com.fubustreams.tv;

import android.app.Activity;
import android.graphics.Color;
import android.os.Bundle;
import android.view.KeyEvent;
import android.view.View;
import android.view.WindowManager;
import android.webkit.CookieManager;
import android.webkit.WebChromeClient;
import android.webkit.WebResourceRequest;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;
import android.widget.FrameLayout;

public class MainActivity extends Activity {
  private static final String APP_URL = "https://fubustreams.fubustreams.workers.dev/";
  private static final String TV_UA =
    "Mozilla/5.0 (Linux; Android 13; GoogleTV) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

  private WebView webView;
  private FrameLayout rootLayout;
  private View customView;
  private WebChromeClient.CustomViewCallback customViewCallback;
  private WebChromeClient chromeClient;

  @Override
  protected void onCreate(Bundle savedInstanceState) {
    super.onCreate(savedInstanceState);
    getWindow().addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);

    rootLayout = new FrameLayout(this);
    rootLayout.setBackgroundColor(Color.parseColor("#0f0f10"));
    setContentView(rootLayout);

    webView = new WebView(this);
    webView.setBackgroundColor(Color.parseColor("#0f0f10"));
    rootLayout.addView(webView, new FrameLayout.LayoutParams(
      FrameLayout.LayoutParams.MATCH_PARENT,
      FrameLayout.LayoutParams.MATCH_PARENT
    ));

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
    ws.setUserAgentString(TV_UA);

    webView.setWebViewClient(new WebViewClient() {
      @Override
      public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
        String host = request.getUrl() != null ? request.getUrl().getHost() : "";
        if (host != null && (host.endsWith("fubustreams.workers.dev") || host.equals("localhost"))) {
          return false;
        }
        // Block unwanted popup tab redirects inside TV WebView
        return true;
      }

      @Override
      public void onPageFinished(WebView view, String url) {
        CookieManager.getInstance().flush();
      }
    });

    chromeClient = new WebChromeClient() {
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
    webView.loadUrl(APP_URL);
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
