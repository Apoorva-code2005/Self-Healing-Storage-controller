# Deploying the demo to the cloud

The whole system (15 storage nodes, the controller API and the dashboard) is one `docker compose` stack,
so deploying it means: **rent one Linux VM, install Docker, run one command.**

## 0. Just need a link for today? (no cloud account)

Your laptop keeps running everything; a free pinggy.io tunnel gives it a public HTTPS link.

```bash
echo "DASHBOARD_PASSWORD=pick-a-password" > .env      # the link exposes the crash buttons
docker compose up -d                                  # restart the dashboard with the password
docker compose --profile share up -d share
docker logs shs-share 2>&1 | grep free.pinggy.net     # the link to send
```

- Visitors first see a pinggy "Caution" page: click **Enter site**, then type the password.
- A free link lasts **60 minutes**; a new one is made automatically (run the `grep` again for it).
- The laptop must stay awake with Docker running. Stop sharing: `docker compose --profile share rm -sf share`.
- The link contains your home IP address, so share it only with people you trust.

## 1. Pick a VM

The stack uses about **1.7 GB of RAM** (measured: ~100 MB per storage node, ~120 MB each for the API and
the dashboard), so take **2 vCPU / 4 GB RAM / 20 GB disk**, Ubuntu 24.04. The storage image is built for both
x86 and ARM.

| Option | Cost for a student | Notes |
|---|---|---|
| Azure for Students | free $100 credit, no card | Size **B2s** (2 vCPU, 4 GB) |
| Oracle Cloud Always Free | free forever (card needed to sign up) | **Ampere A1** shape (ARM), 2 OCPU / 8 GB is plenty |
| DigitalOcean via GitHub Student Pack | free $200 credit | Basic droplet, 4 GB |
| AWS / GCP | t3.medium / e2-medium, a few dollars a week | the 1 GB free-tier VMs are **too small** |

Free "app hosting" tiers (Render, Railway, Streamlit Cloud, Hugging Face) are not suitable: they run one
container, and this project runs 17.

## 2. Open one port

In the VM's firewall / security group allow inbound **TCP 8501** (the dashboard) and SSH (22). Nothing else:
the API (8000) and the storage nodes (9001-9015, consoles 9091-9105) stay bound to `127.0.0.1` on the VM.

## 3. Install and start

```bash
ssh <user>@<vm-ip>
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker $USER && newgrp docker

git clone <your-repo-url> shs && cd shs
cat > .env <<'EOF'
DASHBOARD_BIND=0.0.0.0              # serve the dashboard on the public IP
DASHBOARD_PASSWORD=pick-a-password  # anyone with the link otherwise gets the crash buttons
MINIO_ROOT_PASSWORD=pick-another-one  # 8+ characters
EOF
docker compose up -d --build        # first build takes a few minutes
```

Open `http://<vm-ip>:8501`, enter the password, click **Seed files** and run the demo.
A real crash works the same as on a laptop: `docker stop node-7`, later `docker start node-7` and **Rejoin**.

## 4. After the evaluation

```bash
docker compose down -v   # stops everything and deletes the stored demo data
```

Then delete the VM (or stop it) so the credit is not used up.

## Things to know

- The dashboard is plain HTTP. The password keeps strangers from breaking the demo, but it is sent unencrypted,
  so do not reuse a real password.
- The demo endpoints (seed, damage, reset) are on because `ENV=development` is set for the API in
  `docker-compose.yml`; they are only reachable through the dashboard, not from the internet.
