import pandas as pd
import streamlit as st
from sqlalchemy import create_engine

st.set_page_config(
    page_title="Financial Fraud Detection Dashboard",
    layout="wide"
)

engine = create_engine(
    "postgresql://fraud_user:fraud_pass@localhost:5436/fraud_db"
)

st.title("💳 Real-Time Fraud Detection & Transaction Analytics Dashboard")

summary_df = pd.read_sql("SELECT * FROM mart_transaction_summary", engine)
channel_df = pd.read_sql("SELECT * FROM mart_channel_performance", engine)
fraud_df = pd.read_sql("SELECT * FROM mart_fraud_alerts", engine)
customer_df = pd.read_sql(
    "SELECT * FROM mart_customer_activity ORDER BY total_spent DESC LIMIT 10",
    engine
)
audit_df = pd.read_sql("SELECT * FROM mart_pipeline_audit", engine)

summary = summary_df.iloc[0]

success_rate = (
    summary["successful_transactions"] / summary["total_transactions"]
) * 100

fraud_rate = (
    summary["fraud_alerts"] / summary["total_transactions"]
) * 100

col1, col2, col3, col4 = st.columns(4)

col1.metric("Total Transactions", f"{summary['total_transactions']:,}")
col2.metric("Transaction Value", f"₦{summary['total_transaction_value']:,.2f}")
col3.metric("Success Rate", f"{success_rate:.2f}%")
col4.metric("Fraud Alerts", f"{summary['fraud_alerts']:,}")

st.subheader("Channel Performance")
st.dataframe(channel_df, use_container_width=True)
st.bar_chart(channel_df.set_index("payment_channel")["total_transaction_value"])

st.subheader("Fraud Alerts by City and Risk Level")
st.dataframe(fraud_df, use_container_width=True)

st.subheader("Top Customers by Transaction Value")
st.dataframe(customer_df, use_container_width=True)
st.bar_chart(customer_df.set_index("customer_name")["total_spent"])

st.subheader("Pipeline Audit Summary")
st.dataframe(audit_df, use_container_width=True)

st.subheader("Fraud Rate")
st.metric("Fraud Rate", f"{fraud_rate:.2f}%")