# JimJam Discord Music Bot

A self-hosted Discord music bot built with Python, discord.py, yt-dlp, and Spotify API support. Streams audio from YouTube into Discord voice channels via slash commands. Accepts YouTube URLs, search queries, and Spotify playlist/track URLs.

---

## Prerequisites

This guide assumes a fresh Linux machine with nothing installed.

---

## Step 1 — System Dependencies

Update your package list and install Python, pip, FFmpeg, and build tools:

```bash
sudo apt update && sudo apt upgrade -y
sudo apt install -y python3 python3-full python3-pip ffmpeg git
```

Verify everything installed correctly:

```bash
python3 --version   # should be 3.10 or higher
ffmpeg -version     # should print ffmpeg version info
```

---

## Step 2 — Get the Bot Files

If you have git:

```bash
git clone <your-repo-url>
cd jimjam
```

Or make a folder and copy the files in manually:

```bash
mkdir jimjam && cd jimjam
# copy music_bot.py and requirements.txt into this folder
```

---

## Step 3 — Create a Virtual Environment

```bash
python3 -m venv venv
source venv/bin/activate
```

You should see `(venv)` at the start of your terminal prompt. Run `source venv/bin/activate` every time you open a new terminal before starting the bot.

---

## Step 4 — Install Python Dependencies

```bash
pip install -r requirements.txt
pip install davey
```

> `davey` is required by discord.py 2.6+ for voice support and must be installed separately.

---

## Step 5 — Create a Discord Bot

1. Go to https://discord.com/developers/applications
2. Click **New Application** and give it a name
3. Go to the **Bot** tab on the left
4. Click **Reset Token**, confirm, and copy the token — save it somewhere safe
5. Scroll down and enable **Message Content Intent** under Privileged Gateway Intents
6. Click **Save Changes**

---

## Step 6 — Invite the Bot to Your Server

1. Still in the Developer Portal, go to **OAuth2 → URL Generator**
2. Under **Scopes**, check: `bot` and `applications.commands`
3. Under **Bot Permissions**, check:
   - Connect
   - Speak
   - Send Messages
   - Embed Links
4. Copy the generated URL at the bottom and open it in your browser
5. Select your server and click **Authorize**

---

## Step 7 — Get Spotify API Credentials

The bot uses Spotify only to read track/playlist metadata (no subscription needed).

1. Go to https://developer.spotify.com/dashboard
2. Click **Create App** — name it anything, set the redirect URI to `http://localhost`
3. Copy your **Client ID** and **Client Secret**

---

## Step 8 — Configure Credentials

Open `music_bot.py` and fill in the values near the top:

```python
TOKEN                 = os.environ.get("DISCORD_TOKEN",          "YOUR_BOT_TOKEN_HERE")
SPOTIFY_CLIENT_ID     = os.environ.get("SPOTIFY_CLIENT_ID",     "YOUR_SPOTIFY_CLIENT_ID")
SPOTIFY_CLIENT_SECRET = os.environ.get("SPOTIFY_CLIENT_SECRET", "YOUR_SPOTIFY_CLIENT_SECRET")
```

Or set them as environment variables (recommended — keeps secrets out of your code):

```bash
export DISCORD_TOKEN="your_discord_token"
export SPOTIFY_CLIENT_ID="your_spotify_client_id"
export SPOTIFY_CLIENT_SECRET="your_spotify_client_secret"
```

> **Never share these tokens or commit them to git.**

---

## Step 9 — Run the Bot

Make sure your venv is active, then:

```bash
python music_bot.py
```

You should see:

```
Logged in as JimJam#9617 (ID: ...)
Synced 10 slash command(s)
```

Slash commands may take up to an hour to appear in Discord globally — this is normal.

---

## Usage

Join a voice channel, then use slash commands in any text channel:

| Command | Description |
|---|---|
| `/connect` | Connect the bot to your voice channel |
| `/play <query>` | Play a YouTube URL, search query, or Spotify playlist/track URL |
| `/pause` | Pause playback |
| `/resume` | Resume paused playback |
| `/skip` | Skip to the next song |
| `/stop` | Stop playback and clear the queue |
| `/queue` | Show the current song queue |
| `/nowplaying` | Show the currently playing song |
| `/volume <0-100>` | Adjust the volume |
| `/leave` | Disconnect the bot from voice |

### Supported input for `/play`

- YouTube video URL: `https://youtube.com/watch?v=...`
- YouTube short URL: `https://youtu.be/...`
- Search query: `never gonna give you up`
- Spotify playlist: `https://open.spotify.com/playlist/...`
- Spotify track: `https://open.spotify.com/track/...`

> Spotify links are resolved to YouTube searches — the bot reads the track name and artist from Spotify, then finds it on YouTube. No Spotify subscription needed.

---

## Auto-disconnect

The bot automatically disconnects from voice after **5 minutes** of no humans in the channel. The timer resets if someone joins back. You can change the timeout by editing this line in `music_bot.py`:

```python
AUTO_DISCONNECT_SECONDS = 300  # 5 minutes
```

---

## Keeping the Bot Running (Optional)

To keep the bot running after you close the terminal, use `screen`:

```bash
sudo apt install screen
screen -S jimjam
source venv/bin/activate
python music_bot.py
```

Press `Ctrl+A` then `D` to detach. The bot keeps running in the background. To reattach later:

```bash
screen -r jimjam
```

---

## Troubleshooting

**Slash commands don't appear in Discord**
Wait up to an hour for global propagation. They sync on every startup.

**`davey` or voice error**
Run `pip install davey` inside your venv.

**Songs won't play / FFmpeg errors**
Confirm FFmpeg is installed: `ffmpeg -version`. If missing: `sudo apt install ffmpeg`.

**yt-dlp stops working**
YouTube changes internals frequently. Update yt-dlp: `pip install -U yt-dlp`

**Spotify playlist returns an error**
Make sure the playlist is set to **public** on Spotify. Private playlists require user auth which this bot doesn't support.

**Bot joins voice but plays silence**
Confirm `ffmpeg` is on your PATH: `which ffmpeg`