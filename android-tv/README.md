# Fubustreams Android TV

Self-contained Android TV (Leanback + WebView + Media3 ExoPlayer) wrapper for `https://fubustreams.duckdns.org`.

## Features

- **Leanback TV Launcher**: Appears in the Android TV / Google TV / Fire TV app row (`LEANBACK_LAUNCHER`).
- **TV WebView Shell (`MainActivity`)**: Appends `FubustreamsTV/1.0` to the User-Agent, enables JS/DOM storage and autoplay, blocks known ad/popup hosts, and forwards hardware D-pad, Channel Up/Down, Guide, Info, and Media keys.
- **Native HLS Player (`PlayerActivity`)**: Exposed to the web app via `@JavascriptInterface` (`window.FubuAndroidTV.playHls(url, title)`), backed by `androidx.media3` ExoPlayer HLS with D-pad Play/Pause, 10s Seek, and Back-to-WebView.

## Build APK

### Option 1: Android Studio
1. Open the `android-tv/` folder in **Android Studio** (Ladybug or newer).
2. Let Gradle sync (Android SDK 35 + JDK 17).
3. Run **Build > Build Bundle(s) / APK(s) > Build APK(s)** (or Run directly on an Android TV emulator/device).

### Option 2: Command Line (Gradle)
From `android-tv/`:
```bash
# Debug APK
gradle assembleDebug

# Release APK (unsigned unless signingConfig is added)
gradle assembleRelease
```
Output APK:
`android-tv/app/build/outputs/apk/debug/app-debug.apk`

## Sideload via `adb install`

### 1. Enable Developer Options & ADB Debugging on your TV
- **Google TV / Chromecast / Onn 4K**:
  1. Go to **Settings > System > About**.
  2. Click **Android TV OS build** 7 times until *"You are now a developer!"* appears.
  3. Go to **Settings > System > Developer options** and enable **USB debugging** (and **Network debugging** / **ADB over network** if connecting over Wi-Fi).
- **Amazon Fire TV**:
  1. Go to **Settings > My Fire TV > About**.
  2. Click your device name 7 times to unlock **Developer Options**.
  3. Go to **Settings > My Fire TV > Developer Options** and enable **ADB Debugging** (and **Apps from Unknown Sources** if required).

### 2. Connect & Install
Find your TV's IP address in **Settings > Network & Internet** (e.g. `192.168.1.50`), then run:

```bash
adb connect 192.168.1.50:5555
adb devices
adb install -r android-tv/app/build/outputs/apk/debug/app-debug.apk
```

Accept the **"Allow USB debugging?"** prompt on your TV screen when connecting for the first time.

### 3. Launch from CLI (Optional)
```bash
adb shell monkey -p org.fubustreams.tv -c android.intent.category.LEANBACK_LAUNCHER 1
```
