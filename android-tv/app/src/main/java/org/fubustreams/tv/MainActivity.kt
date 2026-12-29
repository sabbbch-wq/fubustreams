package org.fubustreams.tv

import android.annotation.SuppressLint
import android.content.Intent
import android.graphics.Color
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.Message
import android.view.Gravity
import android.view.KeyEvent
import android.view.View
import android.view.WindowInsets
import android.view.WindowInsetsController
import android.view.WindowManager
import android.webkit.CookieManager
import android.webkit.JavascriptInterface
import android.webkit.WebChromeClient
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.FrameLayout
import android.widget.ProgressBar
import androidx.appcompat.app.AppCompatActivity
import java.io.ByteArrayInputStream
import java.util.Locale

class MainActivity : AppCompatActivity() {

    private lateinit var rootLayout: FrameLayout
    private lateinit var webView: WebView
    private lateinit var loadingSpinner: ProgressBar

    private var customView: View? = null
    private var customViewCallback: WebChromeClient.CustomViewCallback? = null

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)

        rootLayout = FrameLayout(this).apply {
            setBackgroundColor(Color.parseColor("#0F0F10"))
        }
        setContentView(rootLayout)

        webView = WebView(this).apply {
            setBackgroundColor(Color.parseColor("#0F0F10"))
            isFocusable = true
            isFocusableInTouchMode = true
        }
        rootLayout.addView(
            webView,
            FrameLayout.LayoutParams(
                FrameLayout.LayoutParams.MATCH_PARENT,
                FrameLayout.LayoutParams.MATCH_PARENT
            )
        )

        loadingSpinner = ProgressBar(this).apply {
            isIndeterminate = true
        }
        rootLayout.addView(
            loadingSpinner,
            FrameLayout.LayoutParams(
                FrameLayout.LayoutParams.WRAP_CONTENT,
                FrameLayout.LayoutParams.WRAP_CONTENT,
                Gravity.CENTER
            )
        )

        CookieManager.getInstance().apply {
            setAcceptCookie(true)
            setAcceptThirdPartyCookies(webView, true)
        }

        webView.settings.apply {
            javaScriptEnabled = true
            domStorageEnabled = true
            databaseEnabled = true
            mediaPlaybackRequiresUserGesture = false
            mixedContentMode = WebSettings.MIXED_CONTENT_ALWAYS_ALLOW
            useWideViewPort = true
            loadWithOverviewMode = true
            setSupportZoom(false)
            builtInZoomControls = false
            setSupportMultipleWindows(true)
            javaScriptCanOpenWindowsAutomatically = false
            userAgentString = "${userAgentString} FubustreamsTV/1.0"
        }

        webView.addJavascriptInterface(FubuAndroidTvBridge(), "FubuAndroidTV")

        webView.webViewClient = object : WebViewClient() {
            override fun shouldInterceptRequest(
                view: WebView?,
                request: WebResourceRequest?
            ): WebResourceResponse? {
                val url = request?.url
                if (url != null && isBlockedAdRequest(url)) {
                    return emptyBlockedResponse()
                }
                return super.shouldInterceptRequest(view, request)
            }

            override fun shouldOverrideUrlLoading(
                view: WebView?,
                request: WebResourceRequest?
            ): Boolean {
                val host = request?.url?.host?.lowercase(Locale.US).orEmpty()
                if (host == "fubustreams.duckdns.org" ||
                    host.endsWith(".fubustreams.workers.dev") ||
                    host == "localhost"
                ) {
                    return false
                }
                // Keep navigation inside the Fubustreams TV shell and block ad redirects.
                return true
            }

            override fun onPageFinished(view: WebView?, url: String?) {
                loadingSpinner.visibility = View.GONE
                CookieManager.getInstance().flush()
                view?.requestFocus()
            }
        }

        webView.webChromeClient = object : WebChromeClient() {
            override fun onCreateWindow(
                view: WebView?,
                isDialog: Boolean,
                isUserGesture: Boolean,
                resultMsg: Message?
            ): Boolean = false

            override fun onShowCustomView(view: View?, callback: CustomViewCallback?) {
                if (view == null) return
                if (customView != null) {
                    onHideCustomView()
                    return
                }
                customView = view
                customViewCallback = callback
                webView.visibility = View.GONE
                rootLayout.addView(
                    view,
                    FrameLayout.LayoutParams(
                        FrameLayout.LayoutParams.MATCH_PARENT,
                        FrameLayout.LayoutParams.MATCH_PARENT
                    )
                )
                enterImmersiveMode()
            }

            override fun onHideCustomView() {
                val view = customView ?: return
                rootLayout.removeView(view)
                customView = null
                customViewCallback?.onCustomViewHidden()
                customViewCallback = null
                webView.visibility = View.VISIBLE
                enterImmersiveMode()
                webView.requestFocus()
            }
        }

        enterImmersiveMode()
        webView.loadUrl(resolveInitialUrl(intent))
        webView.requestFocus()
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        intent.data?.let { data ->
            val host = data.host?.lowercase(Locale.US).orEmpty()
            if (host == "fubustreams.duckdns.org" || host.endsWith(".fubustreams.workers.dev")) {
                webView.loadUrl(data.toString())
            }
        }
    }

    override fun onWindowFocusChanged(hasFocus: Boolean) {
        super.onWindowFocusChanged(hasFocus)
        if (hasFocus) {
            enterImmersiveMode()
            if (customView == null) {
                webView.requestFocus()
            }
        }
    }

    override fun dispatchKeyEvent(event: KeyEvent): Boolean {
        if (event.action == KeyEvent.ACTION_DOWN) {
            when (event.keyCode) {
                KeyEvent.KEYCODE_BACK -> {
                    if (customView != null) {
                        webView.webChromeClient?.onHideCustomView()
                        return true
                    }
                    if (webView.canGoBack()) {
                        webView.goBack()
                        return true
                    }
                }

                KeyEvent.KEYCODE_CHANNEL_UP -> {
                    evalJs("window.nextChannel && window.nextChannel();")
                    return true
                }

                KeyEvent.KEYCODE_CHANNEL_DOWN -> {
                    evalJs("window.prevChannel && window.prevChannel();")
                    return true
                }

                KeyEvent.KEYCODE_MEDIA_PLAY_PAUSE -> {
                    evalJs("(function(){var v=document.getElementById('hlsVideoPlayer');if(v&&!v.classList.contains('hidden')){v.paused?v.play():v.pause();}})();")
                    return true
                }

                KeyEvent.KEYCODE_MEDIA_PLAY -> {
                    evalJs("(function(){var v=document.getElementById('hlsVideoPlayer');if(v&&!v.classList.contains('hidden'))v.play();})();")
                    return true
                }

                KeyEvent.KEYCODE_MEDIA_PAUSE -> {
                    evalJs("(function(){var v=document.getElementById('hlsVideoPlayer');if(v&&!v.classList.contains('hidden'))v.pause();})();")
                    return true
                }

                KeyEvent.KEYCODE_MENU, KeyEvent.KEYCODE_GUIDE -> {
                    evalJs("window.toggleMiniGuide && window.toggleMiniGuide();")
                    return true
                }

                KeyEvent.KEYCODE_INFO -> {
                    evalJs("window.toggleStatsHud && window.toggleStatsHud();")
                    return true
                }

                KeyEvent.KEYCODE_DPAD_UP,
                KeyEvent.KEYCODE_DPAD_DOWN,
                KeyEvent.KEYCODE_DPAD_LEFT,
                KeyEvent.KEYCODE_DPAD_RIGHT,
                KeyEvent.KEYCODE_DPAD_CENTER,
                KeyEvent.KEYCODE_ENTER -> {
                    if (customView == null && !webView.hasFocus()) {
                        webView.requestFocus()
                    }
                    return webView.dispatchKeyEvent(event)
                }
            }
        } else if (event.action == KeyEvent.ACTION_UP) {
            when (event.keyCode) {
                KeyEvent.KEYCODE_DPAD_UP,
                KeyEvent.KEYCODE_DPAD_DOWN,
                KeyEvent.KEYCODE_DPAD_LEFT,
                KeyEvent.KEYCODE_DPAD_RIGHT,
                KeyEvent.KEYCODE_DPAD_CENTER,
                KeyEvent.KEYCODE_ENTER -> return webView.dispatchKeyEvent(event)
            }
        }
        return super.dispatchKeyEvent(event)
    }

    override fun onDestroy() {
        CookieManager.getInstance().flush()
        webView.destroy()
        super.onDestroy()
    }

    private fun evalJs(script: String) {
        webView.evaluateJavascript(script, null)
    }

    private fun resolveInitialUrl(intent: Intent?): String {
        val data = intent?.data ?: return APP_URL
        val host = data.host?.lowercase(Locale.US).orEmpty()
        return if (host == "fubustreams.duckdns.org" || host.endsWith(".fubustreams.workers.dev")) {
            data.toString()
        } else {
            APP_URL
        }
    }

    @Suppress("DEPRECATION")
    private fun enterImmersiveMode() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            window.insetsController?.let { controller ->
                controller.hide(WindowInsets.Type.statusBars() or WindowInsets.Type.navigationBars())
                controller.systemBarsBehavior =
                    WindowInsetsController.BEHAVIOR_SHOW_TRANSIENT_BARS_BY_SWIPE
            }
        } else {
            window.decorView.systemUiVisibility = (
                View.SYSTEM_UI_FLAG_LAYOUT_STABLE
                    or View.SYSTEM_UI_FLAG_LAYOUT_HIDE_NAVIGATION
                    or View.SYSTEM_UI_FLAG_LAYOUT_FULLSCREEN
                    or View.SYSTEM_UI_FLAG_HIDE_NAVIGATION
                    or View.SYSTEM_UI_FLAG_FULLSCREEN
                    or View.SYSTEM_UI_FLAG_IMMERSIVE_STICKY
                )
        }
    }

    inner class FubuAndroidTvBridge {
        @JavascriptInterface
        fun playHls(url: String?, title: String?) {
            val streamUrl = url?.trim().orEmpty()
            if (streamUrl.isEmpty()) return

            runOnUiThread {
                val playerIntent = Intent(this@MainActivity, PlayerActivity::class.java).apply {
                    putExtra(PlayerActivity.EXTRA_STREAM_URL, streamUrl)
                    putExtra(
                        PlayerActivity.EXTRA_STREAM_TITLE,
                        title?.takeIf { it.isNotBlank() } ?: getString(R.string.player_default_title)
                    )
                }
                startActivity(playerIntent)
            }
        }

        @JavascriptInterface
        fun isNativePlayerAvailable(): Boolean = true
    }

    companion object {
        private const val APP_URL = "https://fubustreams.duckdns.org"

        private val AD_HOSTS = setOf(
            "doubleclick.net", "googlesyndication.com", "googleadservices.com",
            "googletagmanager.com", "googletagservices.com", "adservice.google.com",
            "popads.net", "popcash.net", "propellerads.com", "monetag.com", "adsterra.com",
            "adsco.re", "hilltopads.net", "exoclick.com", "juicyads.com", "trafficjunky.net",
            "profitableratecpmnetwork.com", "highperformanceformat.com", "onclickalgo.com",
            "onclkds.com", "acscdn.com", "aclib.net", "a-ads.com", "ad-maven.com",
            "admaven.com", "bidvertiser.com", "clickadu.com", "cpmstar.com", "mgid.com",
            "revcontent.com", "taboola.com", "outbrain.com", "pubmatic.com", "criteo.com",
            "openx.net", "rubiconproject.com", "appnexus.com", "adnxs.com", "casalemedia.com",
            "amazon-adsystem.com", "histats.com", "whos.amung.us", "clarity.ms",
            "mc.yandex.ru", "tsyndicate.com", "realsrv.com", "magsrv.com", "clickaine.com",
            "trafficstars.com", "ero-advertising.com", "adtng.com", "puhtml.com",
            "wpadmngr.com", "bidgear.com", "ezoic.net", "mediavine.com", "adthrive.com",
            "popmyads.com", "propu.sh"
        )

        private fun isBlockedAdRequest(uri: Uri): Boolean {
            val host = uri.host?.lowercase(Locale.US) ?: return false
            if (host == "fubustreams.duckdns.org" || host.endsWith(".fubustreams.workers.dev")) {
                return false
            }
            val full = uri.toString().lowercase(Locale.US)
            if (full.contains(".m3u8") || full.contains(".mpd") ||
                full.contains(".ts?") || full.endsWith(".ts") || full.contains(".m4s")
            ) {
                return false
            }
            if (AD_HOSTS.any { host == it || host.endsWith(".$it") }) {
                return true
            }
            val path = uri.path?.lowercase(Locale.US).orEmpty()
            return path.contains("popunder") ||
                path.contains("popads") ||
                path.contains("aclib") ||
                path.contains("adserver") ||
                path.endsWith("/ads.js") ||
                path.endsWith("/ad.js") ||
                path.contains("monetag") ||
                path.contains("pagead")
        }

        private fun emptyBlockedResponse(): WebResourceResponse =
            WebResourceResponse("text/plain", "utf-8", ByteArrayInputStream(ByteArray(0)))
    }
}
