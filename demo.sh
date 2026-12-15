#!/usr/bin/env bash
set -e
cd ~/Desktop/scx61-nfmr-arabic-news
docker compose up -d
docker compose exec -T node0 bash -c "pip install -q -r /app/app/requirements.txt" || true
docker compose exec -T node0 pkill -f "streamlit run app/app.py" || true
sleep 1
docker compose exec -d node0 bash -c "cd /app && PYTHONPATH=/app streamlit run app/app.py --server.port 8501 --server.address 0.0.0.0 --server.headless true > /tmp/streamlit.log 2>&1"
sleep 6
start http://localhost:8501
