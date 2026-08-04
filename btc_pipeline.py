import requests
import psycopg2
import pandas as pd
import numpy as np
from datetime import datetime
from apscheduler.schedulers.blocking import BlockingScheduler

import os

DB_CONFIG = {
    "host": os.environ.get("DB_HOST"),
    "port": int(os.environ.get("DB_PORT", 6543)),
    "database": os.environ.get("DB_NAME"),
    "user": os.environ.get("DB_USER"),
    "password": os.environ.get("DB_PASSWORD"),
    "sslmode": "require"
}

def get_btc_price():
    url = "https://api.coingecko.com/api/v3/simple/price"
    params = {
        "ids": "bitcoin",
        "vs_currencies": "usd",
        "include_24hr_change": "true",
        "include_1hr_change": "true"
    }
    response = requests.get(url, params=params, timeout=10)
    data = response.json()["bitcoin"]
    return {
        "price_usd": data["usd"],
        "pct_change_1h": data.get("usd_1h_change", 0),
        "pct_change_24h": data.get("usd_24h_change", 0)
    }

def get_historical_prices(conn):
    query = "SELECT price_usd FROM btc_prices ORDER BY timestamp DESC LIMIT 30"
    df = pd.read_sql(query, conn)
    return df["price_usd"].astype(float).tolist()

def calculate_indicators(prices, current_price):
    prices = [current_price] + prices

    ma7  = np.mean(prices[:7])  if len(prices) >= 7  else None
    ma30 = np.mean(prices[:30]) if len(prices) >= 30 else None

    volatility = np.std(prices[:7]) if len(prices) >= 7 else None

    # RSI
    rsi = None
    if len(prices) >= 15:
        deltas = np.diff(prices[:15])
        gains  = np.where(deltas > 0, deltas, 0)
        losses = np.where(deltas < 0, -deltas, 0)
        avg_gain = np.mean(gains)
        avg_loss = np.mean(losses)
        if avg_loss == 0:
            rsi = 100.0
        else:
            rs  = avg_gain / avg_loss
            rsi = 100 - (100 / (1 + rs))

    return ma7, ma30, rsi, volatility

def insert_data(conn, price_data, ma7, ma30, rsi, volatility):
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO btc_prices 
        (timestamp, price_usd, ma7, ma30, rsi, volatility, pct_change_1h, pct_change_24h)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        datetime.utcnow(),
        price_data["price_usd"],
        ma7, ma30, rsi, volatility,
        price_data["pct_change_1h"],
        price_data["pct_change_24h"]
    ))
    conn.commit()
    cursor.close()

def run_pipeline():
    print(f"[{datetime.utcnow()}] Fetching BTC price...")
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        price_data = get_btc_price()
        historical = get_historical_prices(conn)
        ma7, ma30, rsi, volatility = calculate_indicators(historical, price_data["price_usd"])
        insert_data(conn, price_data, ma7, ma30, rsi, volatility)
        conn.close()
        rsi_str = f"{rsi:.2f}" if rsi else "N/A"
        ma7_str = f"{ma7:.2f}" if ma7 else "N/A"
        print(f"  BTC: ${price_data['price_usd']:,.2f} | MA7: {ma7_str} | RSI: {rsi_str}")
    except Exception as e:
        print(f"  ERROR: {e}")

if __name__ == "__main__":
    print("BTC Pipeline starting...")
    run_pipeline()  # langsung run sekali dulu
    
    scheduler = BlockingScheduler()
    scheduler.add_job(run_pipeline, "interval", minutes=5)
    print("Scheduler running, fetch every 5 minutes. Ctrl+C to stop.")
    scheduler.start()