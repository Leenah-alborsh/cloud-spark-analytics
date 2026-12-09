"""Render every page of the web app with Streamlit's AppTest against the mocked AWS state."""
import os, sys
os.environ.setdefault("AWS_ENDPOINT_URL", "http://127.0.0.1:5005")
os.environ.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", AWS_DEFAULT_REGION="us-east-2",
                  CPDS_CONFIG="/tmp/cpds-test.env")
from streamlit.testing.v1 import AppTest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
at = AppTest.from_file(os.path.join(ROOT, "app/streamlit_app.py"), default_timeout=60)
at.run()
assert not at.exception, at.exception
at.text_input[0].input("wrong")
at.button[0].click().run()
assert any("Wrong password" in e.value for e in at.error), "wrong password not rejected"
at.text_input[0].input("test-pass")
at.button[0].click().run()
assert not at.exception, at.exception
print("login ok; title:", at.title[0].value if at.title else None)

for page in ["Overview", "Datasets", "New job", "Jobs & cluster", "Results", "Performance"]:
    at.sidebar.radio[0].set_value(page).run()
    if at.exception:
        print("EXCEPTION on", page)
        for e in at.exception:
            print(e.value)
            print("\n".join(e.stack_trace[-8:]))
        sys.exit(1)
    subheaders = [h.value for h in at.subheader] + [h.value for h in at.header]
    print(f"{page:15} ok | titles: {[t.value for t in at.title]} | headers: {subheaders[:6]} | "
          f"metrics: {len(at.metric)} | tables: {len(at.dataframe)} | warnings: {[w.value[:60] for w in at.warning]}")

# New job page: pick the taxi dataset (preset on) and check the defaults are filled in
at.sidebar.radio[0].set_value("New job").run()
taxi = [o for o in at.selectbox[0].options if "nyc-taxi-full" in o]
at.selectbox[0].select_index(at.selectbox[0].options.index(taxi[0])).run()
assert not at.exception, at.exception
print("taxi preset toggle:", at.toggle[0].value, "| target:", [s.value for s in at.selectbox if s.label.startswith("Target")])
print("multiselect defaults:", {m.label[:30]: m.value[:4] for m in at.multiselect})
print("UI CHECKS PASSED")

# submit the taxi job from the New job page and check it reached DynamoDB and EC2
sys.path.insert(0, os.path.join(ROOT, "app"))
from backend import Backend
b = Backend()
n_jobs = len(b.list_jobs())
submit = [btn for btn in at.button if btn.label == "Submit the job"][0]
submit.click().run()
assert not at.exception, at.exception
print("after submit:", [s.value[:90] for s in at.success], [e.value[:90] for e in at.error])
jobs = b.list_jobs()
assert len(jobs) == n_jobs + 1
new = jobs[0]
import json as _json
spec = _json.loads(new["spec"])
print("new job:", new["job_id"], new["status"], new["workers"], "| tasks:", [t["name"] for t in spec["tasks"]],
      "| prep keys:", sorted(k for k, v in spec["prep"].items() if v))
print("cluster:", [(i["role"], i["state"]) for i in b.cluster_instances()])
print("SUBMIT CHECK PASSED")
