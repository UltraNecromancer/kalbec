# 🚀 AWS Deployment Guide — Scalping Bot (Beginner Friendly)

> This guide assumes you have **never used AWS before**. Every click is explained.

---

## PART 1: Create Your AWS Account (Skip If You Already Have One)

1. Go to [https://aws.amazon.com](https://aws.amazon.com)
2. Click **"Create an AWS Account"** (top right)
3. Enter your email, password, and account name
4. Enter your credit/debit card details (you won't be charged yet)
5. Choose **"Basic Support - Free"** plan
6. Sign in to your new account

---

## PART 2: Launch Your Server (EC2 Instance)

### 2.1 — Open EC2

1. After signing in, you'll see the **AWS Management Console**
2. In the **search bar at the top**, type `EC2` and click on **"EC2"**

### 2.2 — Change Region to Singapore

1. Look at the **top-right corner** of the page, next to your account name
2. You'll see a region name like "N. Virginia" or "Ohio"
3. **Click on it** → a dropdown appears
4. Select **"Asia Pacific (Singapore) ap-southeast-1"**
5. The page will refresh — you're now in Singapore region

### 2.3 — Launch Instance

1. Click the **orange "Launch instance"** button
2. Fill in these settings:

**Name:**
```
scalping-bot
```

**Application and OS Images (AMI):**
- Click **"Ubuntu"** (it will have an orange icon)
- Make sure it says **"Ubuntu Server 24.04 LTS"**
- Architecture: keep **64-bit (x86)**

**Instance type:**
- Select **`t3.micro`** (type "t3.micro" in the search box)
- This costs about $7/month and is more than enough

**Key pair (login):**
- Click **"Create new key pair"**
- Key pair name: `scalping-bot-key`
- Key pair type: **RSA**
- Private key file format: **`.pem`**
- Click **"Create key pair"**
- ⚠️ A file called `scalping-bot-key.pem` will download — **SAVE THIS FILE, you need it to connect!**

**Network settings:**
- Click **"Edit"** button on the right
- Under "Security group name", enter: `scalping-bot-sg`
- There should be one rule already: **SSH, Port 22**
- Under "Source type", select **"My IP"** (this restricts access to only your computer)

**Configure storage:**
- Enter `8` GiB (this is the default and is enough)

### 2.4 — Launch!

1. Click **"Launch instance"** at the bottom
2. You'll see a green success message
3. Click **"View all instances"**
4. Your instance will show "Running" with a green circle after about 30 seconds
5. **Click on your instance** → in the details below, find **"Public IPv4 address"**
6. **Copy this IP address** — you'll need it in the next step

> Example: `13.212.xxx.xxx`

---

## PART 3: Connect to Your Server

### Windows Users (Using PowerShell)

1. Open **PowerShell** (search "PowerShell" in Windows Start menu)
2. Navigate to where your `.pem` file was downloaded:
```powershell
cd C:\Users\YourName\Downloads
```
3. Connect to your server (replace `YOUR_IP` with the IP you copied):
```powershell
ssh -i scalping-bot-key.pem ubuntu@YOUR_IP
```
4. If it asks **"Are you sure you want to continue connecting?"** → type `yes` and press Enter
5. You should see something like:
```
ubuntu@ip-172-31-xx-xx:~$
```
**You're now inside your AWS server!** 🎉

> ⚠️ If PowerShell gives a permissions error about the .pem file, run this first:
> ```powershell
> icacls scalping-bot-key.pem /inheritance:r /grant:r "%USERNAME%:R"
> ```

### Alternative: Use PuTTY (Windows)

1. Download PuTTY from [https://www.putty.org](https://www.putty.org)
2. Open **PuTTYgen** → Load your `.pem` file → Save as `.ppk`
3. Open **PuTTY** → Host Name: `ubuntu@YOUR_IP` → Under SSH > Auth → Browse to your `.ppk` file → Click "Open"

---

## PART 4: Upload Your Bot Code to the Server

### Option A: Using PowerShell (from your local PC)

Open a **NEW** PowerShell window (keep the SSH one open) and run:

```powershell
cd "C:\Users\prashant\OneDrive\Desktop\MAIN"
scp -i C:\Users\YourName\Downloads\scalping-bot-key.pem -r "SCALPING BOT" ubuntu@YOUR_IP:/home/ubuntu/scalping-bot
```

This uploads your entire bot folder to the server.

### Option B: Using FileZilla (Easier, Visual)

1. Download FileZilla from [https://filezilla-project.org](https://filezilla-project.org)
2. Open FileZilla
3. Go to **Edit → Settings → SFTP** → Click **"Add key file"** → select your `.pem` file
4. At the top of FileZilla:
   - **Host:** `sftp://YOUR_IP`
   - **Username:** `ubuntu`
   - **Port:** `22`
   - Click **"Quickconnect"**
5. On the **left side** (your PC), navigate to `C:\Users\prashant\OneDrive\Desktop\MAIN\SCALPING BOT`
6. On the **right side** (server), you should see `/home/ubuntu/`
7. **Right-click** on the right side → Create directory → name it `scalping-bot`
8. **Double-click** `scalping-bot` to enter it
9. **Select ALL files** on the left side → **drag them to the right side**
10. Wait for upload to complete

### Verify the upload worked

In your **SSH window** (the one connected to the server), run:
```bash
ls /home/ubuntu/scalping-bot/
```

You should see:
```
main.py  backtest.py  requirements.txt  deploy  DEPLOY.md  .env
```

> ⚠️ **If `.env` is missing** (hidden files sometimes don't upload), create it manually — see Step 5.

---

## PART 5: Create .env File on Server (If Not Uploaded)

If `.env` didn't upload, create it manually:

```bash
cd /home/ubuntu/scalping-bot
nano .env
```

This opens a text editor. Paste **exactly** this (with your real keys):

```
BYBIT_API_KEY=paste_your_bybit_api_key_here
BYBIT_API_SECRET=paste_your_bybit_api_secret_here
DISCORD_TOKEN=paste_your_discord_bot_token_here
DISCORD_USER_ID=paste_your_discord_user_id_here
DISCORD_CHANNEL_NAME=trading
```

To save and exit:
1. Press `Ctrl + O` (that's the letter O, not zero)
2. Press `Enter` to confirm
3. Press `Ctrl + X` to exit

Verify it saved:
```bash
cat .env
```
You should see your keys printed.

---

## PART 6: Run the Setup Script (This Does Everything)

```bash
cd /home/ubuntu/scalping-bot
chmod +x deploy/setup.sh
sudo ./deploy/setup.sh
```

**What this does automatically:**
1. Updates Linux packages
2. Installs Python 3.11
3. Creates a virtual environment
4. Installs pybit, discord.py, python-dotenv
5. Sets up auto-restart service
6. Starts the bot

At the end you'll see either:
- ✅ `BOT IS RUNNING!` → You're done!
- ❌ `BOT FAILED TO START` → See Troubleshooting below

---

## PART 7: Verify Bot Is Working

### Check 1: Service status
```bash
sudo systemctl status scalping-bot
```
You should see **"active (running)"** in green.

### Check 2: Live logs
```bash
sudo journalctl -u scalping-bot -f
```
You should see the bot startup messages (EMAs loading, WebSocket connecting, etc.)

Press `Ctrl + C` to stop watching logs.

### Check 3: Discord
Open Discord and go to your trading channel. The bot should be online and you should see the startup message and hourly heartbeats.

---

## PART 8: Commands You'll Use Every Day

| What you want to do | Type this command |
|---------------------|-------------------|
| Check if bot is running | `sudo systemctl status scalping-bot` |
| Watch live logs | `sudo journalctl -u scalping-bot -f` |
| See last 50 log lines | `sudo journalctl -u scalping-bot -n 50` |
| Restart the bot | `sudo systemctl restart scalping-bot` |
| Stop the bot | `sudo systemctl stop scalping-bot` |
| Start the bot | `sudo systemctl start scalping-bot` |
| Logs from last 1 hour | `sudo journalctl -u scalping-bot --since "1 hour ago"` |
| Connect to server | `ssh -i scalping-bot-key.pem ubuntu@YOUR_IP` |
| Disconnect from server | Type `exit` |

> 💡 The bot will keep running even after you disconnect from SSH. That's the whole point!

---

## Troubleshooting

### "Permission denied" when connecting via SSH
```bash
# On Windows PowerShell, fix .pem permissions:
icacls scalping-bot-key.pem /inheritance:r /grant:r "%USERNAME%:R"
```

### Bot failed to start
```bash
# Check what went wrong:
sudo journalctl -u scalping-bot -n 30
```
Common issues:
- **Missing .env** → Check Part 5
- **Wrong Python version** → Run `python3.11 --version`
- **Missing dependency** → Run `/home/ubuntu/scalping-bot/venv/bin/pip install -r requirements.txt`

### "Address already in use" or bot seems stuck
```bash
# Kill all Python processes and restart:
sudo pkill -f python
sudo systemctl restart scalping-bot
```

### Need to update bot code
After making changes on your PC, re-upload and restart:
```powershell
# From your local PC (PowerShell):
scp -i scalping-bot-key.pem "C:\Users\prashant\OneDrive\Desktop\MAIN\SCALPING BOT\main.py" ubuntu@YOUR_IP:/home/ubuntu/scalping-bot/main.py
```
Then in your SSH window:
```bash
sudo systemctl restart scalping-bot
```

---

## Cost

| What | Monthly Cost |
|------|-------------|
| t3.micro server | ~$7.50 |
| Storage (8GB) | ~$0.64 |
| Network | ~$1-2 |
| **Total** | **~$9-10/month** |

---

## Security Checklist

- ✅ SSH restricted to your IP only (not 0.0.0.0/0)
- ✅ `.env` file has correct permissions (only you can read it)
- ✅ Never share your `.pem` key file with anyone
- ✅ Never post your `.env` or API keys anywhere
- ✅ Set up AWS billing alerts (AWS Console → Billing → Budgets → Create budget → $20 monthly)


---

📡 Signals: [free trading signals — daily picks](https://194-242-56-10.sslip.io/m/gh)
