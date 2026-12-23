import json
import time
from kafka import KafkaConsumer
import pandas as pd
from poll_response_api import PollResponseAPI
import streamlit as st

st.set_page_config(page_title="Live Poll App", layout="wide")

st.title("📊 Live Event Poll Dashboard")
st.markdown(
    "Real-time stream processing of conference poll responses via Apache Kafka."
)
st.divider()

questions = PollResponseAPI.survey_questions
q1_text = questions[0]["Q"]
q1_options = questions[0]["A"]

q2_text = questions[1]["Q"]
q2_options = questions[1]["A"]

q3_text = questions[2]["Q"]
q3_options = questions[2]["A"]

if "poll_records" not in st.session_state:
  st.session_state.poll_records = []
if "seen_ids" not in st.session_state:
  st.session_state.seen_ids = set()


@st.cache_resource
def get_consumer():
  return KafkaConsumer(
      "poll-topic",
      bootstrap_servers=["localhost:9092"],
      auto_offset_reset="earliest",
      enable_auto_commit=True,
      group_id="live-poll-dashboard-group",
      value_deserializer=lambda x: json.loads(x.decode("utf-8")),
      consumer_timeout_ms=1000,
  )


consumer = get_consumer()

message_pack = consumer.poll(timeout_ms=500, max_records=10)
for tp, messages in message_pack.items():
  for msg in messages:
    data = msg.value
    ans_id = data.get("answer_id")

    if ans_id not in st.session_state.seen_ids:
      st.session_state.seen_ids.add(ans_id)

      answer_dict = {"Answer ID": ans_id}
      for item in data.get("answer_array", []):
        for k, v in item.items():
          if k == q1_text:
            answer_dict["Q1"] = str(v)
          elif k == q2_text:
            answer_dict["Q2"] = str(v)
          elif k == q3_text:
            answer_dict["Q3"] = str(v)

      st.session_state.poll_records.append(answer_dict)

df = pd.DataFrame(st.session_state.poll_records)

total_count = len(df)
st.metric(label="Total Responses Received", value=total_count)
st.divider()

st.subheader(f"Q1: {q1_text}")
if not df.empty and "Q1" in df.columns:
  q1_counts = df["Q1"].value_counts()
  q1_chart_df = pd.DataFrame(
      {"Count": [q1_counts.get(opt, 0) for opt in q1_options]}, index=q1_options
  )
  st.bar_chart(q1_chart_df)
else:
  st.info("Waiting for Q1 data...")

st.subheader(f"Q2: {q2_text}")
if not df.empty and "Q2" in df.columns:
  q2_counts = df["Q2"].value_counts()
  q2_chart_df = pd.DataFrame(
      {"Count": [q2_counts.get(opt, 0) for opt in q2_options]}, index=q2_options
  )
  st.bar_chart(q2_chart_df)
else:
  st.info("Waiting for Q2 data...")

st.subheader(f"Q3: {q3_text}")
if not df.empty and "Q3" in df.columns:
  q3_counts = df["Q3"].value_counts()
  q3_chart_df = pd.DataFrame(
      {"Count": [q3_counts.get(opt, 0) for opt in q3_options]}, index=q3_options
  )
  st.bar_chart(q3_chart_df)
else:
  st.info("Waiting for Q3 data...")

st.divider()

st.subheader("📋 Response Records")
if not df.empty:
  st.dataframe(df[["Answer ID", "Q1", "Q2", "Q3"]], use_container_width=True)
else:
  st.info("No responses captured yet.")

st.divider()

st.markdown(
    "<h4 style='text-align: center; color: gray;'>App created by Alishba"
    " Naeem</h4>",
    unsafe_allow_html=True,
)

time.sleep(1)
st.rerun()