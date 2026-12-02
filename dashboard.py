# Author: Natoli Mayu
# CSCI 312 - Final Task
# Real-Time Cryptocurrency Dashboard

import json
import threading
from collections import deque
from kafka import KafkaConsumer
from dash import Dash, dcc, html, Input, Output
import plotly.graph_objects as go

history = {
    "BTC": deque(maxlen=300),
    "ETH": deque(maxlen=300)
}

lock = threading.Lock()

# Consume live messages from Kafka
def consume_data():
    consumer = KafkaConsumer(
        "crypto-prices",
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        value_deserializer=lambda x: json.loads(x.decode("utf-8"))
    )

    for message in consumer:
        data = message.value
        symbol = data["symbol"]

        if symbol in history:
            with lock:
                history[symbol].append(data)

        print(f"Received: {data}", flush=True)

threading.Thread(
    target=consume_data,
    daemon=True
).start()

app = Dash(__name__)
app.title = "CryptoStream Dashboard"

card_style = {
    "backgroundColor": "#182235",
    "padding": "24px",
    "borderRadius": "14px",
    "flex": "1",
    "minWidth": "220px",
    "border": "1px solid #334155"
}

app.layout = html.Div([

    html.H1("CryptoStream", style={
        "fontSize": "38px",
        "marginBottom": "5px"
    }),

    html.P(
        "Real-Time Cryptocurrency Monitoring Dashboard",
        style={"color": "#94a3b8", "fontSize": "18px"}
    ),

    html.P(
        "Coinbase API | Apache Kafka | Apache Spark | Plotly",
        style={"color": "#38bdf8"}
    ),

    html.Hr(style={"borderColor": "#334155"}),

    html.Div([
        html.Div([
            html.H3("Bitcoin (BTC)"),
            html.H1(id="btc-price"),
            html.P(id="btc-change")
        ], style=card_style),

        html.Div([
            html.H3("Ethereum (ETH)"),
            html.H1(id="eth-price"),
            html.P(id="eth-change")
        ], style=card_style)

    ], style={
        "display": "flex",
        "gap": "20px",
        "flexWrap": "wrap"
    }),

    html.P(id="status", style={
        "color": "#4ade80",
        "marginTop": "25px"
    }),

    dcc.Graph(id="btc-chart"),
    dcc.Graph(id="eth-chart"),

    dcc.Interval(
        id="refresh",
        interval=5000,
        n_intervals=0
    ),

    html.Footer(
        "CSCI 312 Final Task | Real-Time Data Streaming",
        style={
            "textAlign": "center",
            "color": "#94a3b8",
            "padding": "20px"
        }
    )

], style={
    "backgroundColor": "#0f172a",
    "color": "#f8fafc",
    "minHeight": "100vh",
    "padding": "30px",
    "fontFamily": "Arial, sans-serif"
})


def create_chart(records, title, color):
    fig = go.Figure()

    fig.add_trace(go.Scatter(
        x=[r["timestamp"] for r in records],
        y=[r["price"] for r in records],
        mode="lines+markers",
        line={"color": color, "width": 2},
        marker={"size": 4},
        name=title
    ))

    fig.update_layout(
        title=title,
        template="plotly_dark",
        paper_bgcolor="#182235",
        plot_bgcolor="#182235",
        xaxis_title="Time (UTC)",
        yaxis_title="Price (USD)",
        height=350,
        margin={"t": 60, "b": 50, "l": 70, "r": 30}
    )

    return fig


def price_summary(records):
    if not records:
        return "Waiting for data...", ""

    latest = records[-1]["price"]
    first = records[0]["price"]
    change = ((latest - first) / first) * 100

    return (
        f"${latest:,.2f}",
        f"{change:+.3f}% over displayed period"
    )


@app.callback(
    Output("btc-price", "children"),
    Output("eth-price", "children"),
    Output("btc-change", "children"),
    Output("eth-change", "children"),
    Output("btc-chart", "figure"),
    Output("eth-chart", "figure"),
    Output("status", "children"),
    Input("refresh", "n_intervals")
)
def update_dashboard(n):
    with lock:
        btc = list(history["BTC"])
        eth = list(history["ETH"])

    btc_price, btc_change = price_summary(btc)
    eth_price, eth_change = price_summary(eth)

    status = (
        f"Kafka records displayed: {len(btc) + len(eth)}"
        " | Refresh interval: 5 seconds"
    )

    return (
        btc_price,
        eth_price,
        btc_change,
        eth_change,
        create_chart(btc, "Bitcoin Price History", "#f59e0b"),
        create_chart(eth, "Ethereum Price History", "#818cf8"),
        status
    )


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=8050, debug=False)
