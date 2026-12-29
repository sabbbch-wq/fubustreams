package org.fubustreams.tv

import android.graphics.Color
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.util.TypedValue
import android.view.Gravity
import android.view.KeyEvent
import android.view.View
import android.view.WindowInsets
import android.view.WindowInsetsController
import android.view.WindowManager
import android.widget.FrameLayout
import android.widget.TextView
import android.widget.Toast
import androidx.annotation.OptIn
import androidx.appcompat.app.AppCompatActivity
import androidx.media3.common.MediaItem
import androidx.media3.common.PlaybackException
import androidx.media3.common.Player
import androidx.media3.common.util.UnstableApi
import androidx.media3.datasource.DefaultHttpDataSource
import androidx.media3.exoplayer.ExoPlayer
import androidx.media3.exoplayer.hls.HlsMediaSource
import androidx.media3.ui.AspectRatioFrameLayout
import androidx.media3.ui.PlayerView
import kotlin.math.max

class PlayerActivity : AppCompatActivity() {

    private lateinit var playerView: PlayerView
    private lateinit var titleOverlay: TextView
    private var player: ExoPlayer? = null

    private var streamUrl: String = ""
    private var streamTitle: String = ""

    @OptIn(UnstableApi::class)
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)

        streamUrl = intent.getStringExtra(EXTRA_STREAM_URL).orEmpty().trim()
        streamTitle = intent.getStringExtra(EXTRA_STREAM_TITLE)
            ?.takeIf { it.isNotBlank() }
            ?: getString(R.string.player_default_title)

        if (streamUrl.isEmpty()) {
            finish()
            return
        }

        val root = FrameLayout(this).apply {
            setBackgroundColor(Color.BLACK)
        }

        playerView = PlayerView(this).apply {
            setBackgroundColor(Color.BLACK)
            useController = true
            controllerAutoShow = true
            controllerShowTimeoutMs = 4000
            resizeMode = AspectRatioFrameLayout.RESIZE_MODE_FIT
            setShowBuffering(PlayerView.SHOW_BUFFERING_WHEN_PLAYING)
        }
        root.addView(
            playerView,
            FrameLayout.LayoutParams(
                FrameLayout.LayoutParams.MATCH_PARENT,
                FrameLayout.LayoutParams.MATCH_PARENT
            )
        )

        titleOverlay = TextView(this).apply {
            text = streamTitle
            setTextColor(Color.WHITE)
            setTextSize(TypedValue.COMPLEX_UNIT_SP, 20f)
            setBackgroundColor(Color.parseColor("#88000000"))
            setPadding(32, 18, 32, 18)
            visibility = View.VISIBLE
        }
        root.addView(
            titleOverlay,
            FrameLayout.LayoutParams(
                FrameLayout.LayoutParams.WRAP_CONTENT,
                FrameLayout.LayoutParams.WRAP_CONTENT,
                Gravity.TOP or Gravity.START
            ).apply {
                setMargins(36, 28, 36, 0)
            }
        )

        playerView.setControllerVisibilityListener(
            PlayerView.ControllerVisibilityListener { visibility ->
                titleOverlay.visibility = visibility
            }
        )

        setContentView(root)
        enterImmersiveMode()
    }

    override fun onStart() {
        super.onStart()
        initializePlayer()
    }

    override fun onStop() {
        super.onStop()
        releasePlayer()
    }

    override fun onWindowFocusChanged(hasFocus: Boolean) {
        super.onWindowFocusChanged(hasFocus)
        if (hasFocus) {
            enterImmersiveMode()
        }
    }

    @OptIn(UnstableApi::class)
    private fun initializePlayer() {
        if (player != null || streamUrl.isEmpty()) return

        val httpDataSourceFactory = DefaultHttpDataSource.Factory()
            .setUserAgent("FubustreamsTV/1.0 (AndroidTV; Media3)")
            .setAllowCrossProtocolRedirects(true)
            .setConnectTimeoutMs(15_000)
            .setReadTimeoutMs(15_000)

        val hlsMediaSource = HlsMediaSource.Factory(httpDataSourceFactory)
            .setAllowChunklessPreparation(true)
            .createMediaSource(MediaItem.fromUri(Uri.parse(streamUrl)))

        val exoPlayer = ExoPlayer.Builder(this).build().apply {
            setMediaSource(hlsMediaSource)
            playWhenReady = true
            addListener(object : Player.Listener {
                override fun onPlayerError(error: PlaybackException) {
                    Toast.makeText(
                        this@PlayerActivity,
                        "${getString(R.string.player_error_title)}: ${error.errorCodeName}",
                        Toast.LENGTH_LONG
                    ).show()
                }
            })
            prepare()
        }

        player = exoPlayer
        playerView.player = exoPlayer
        playerView.showController()
    }

    private fun releasePlayer() {
        playerView.player = null
        player?.release()
        player = null
    }

    @OptIn(UnstableApi::class)
    override fun dispatchKeyEvent(event: KeyEvent): Boolean {
        val exo = player
        if (event.action == KeyEvent.ACTION_DOWN && exo != null) {
            when (event.keyCode) {
                KeyEvent.KEYCODE_BACK,
                KeyEvent.KEYCODE_ESCAPE -> {
                    finish()
                    return true
                }

                KeyEvent.KEYCODE_MEDIA_PLAY_PAUSE -> {
                    togglePlayPause(exo)
                    playerView.showController()
                    return true
                }

                KeyEvent.KEYCODE_MEDIA_PLAY -> {
                    exo.play()
                    playerView.showController()
                    return true
                }

                KeyEvent.KEYCODE_MEDIA_PAUSE -> {
                    exo.pause()
                    playerView.showController()
                    return true
                }

                KeyEvent.KEYCODE_MEDIA_REWIND -> {
                    seekBy(exo, -SEEK_STEP_MS)
                    playerView.showController()
                    return true
                }

                KeyEvent.KEYCODE_MEDIA_FAST_FORWARD -> {
                    seekBy(exo, SEEK_STEP_MS)
                    playerView.showController()
                    return true
                }

                KeyEvent.KEYCODE_DPAD_CENTER,
                KeyEvent.KEYCODE_ENTER -> {
                    if (!playerView.isControllerFullyVisible) {
                        togglePlayPause(exo)
                        playerView.showController()
                        return true
                    }
                }

                KeyEvent.KEYCODE_DPAD_LEFT -> {
                    if (!playerView.isControllerFullyVisible) {
                        seekBy(exo, -SEEK_STEP_MS)
                        playerView.showController()
                        return true
                    }
                }

                KeyEvent.KEYCODE_DPAD_RIGHT -> {
                    if (!playerView.isControllerFullyVisible) {
                        seekBy(exo, SEEK_STEP_MS)
                        playerView.showController()
                        return true
                    }
                }
            }
        }
        return super.dispatchKeyEvent(event)
    }

    private fun togglePlayPause(exo: ExoPlayer) {
        if (exo.isPlaying) {
            exo.pause()
        } else {
            exo.play()
        }
    }

    private fun seekBy(exo: ExoPlayer, deltaMs: Long) {
        val target = max(0L, exo.currentPosition + deltaMs)
        val duration = exo.duration
        if (duration > 0 && target > duration) {
            exo.seekTo(duration)
        } else {
            exo.seekTo(target)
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

    companion object {
        const val EXTRA_STREAM_URL = "extra_stream_url"
        const val EXTRA_STREAM_TITLE = "extra_stream_title"
        private const val SEEK_STEP_MS = 10_000L
    }
}
