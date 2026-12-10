import json, sys, os
src, dst = sys.argv[1], sys.argv[2]
TOP = ["eventTime","eventSource","eventName","awsRegion","sourceIPAddress","userAgent",
       "errorCode","errorMessage","eventType","eventID","requestID","recipientAccountId","eventVersion"]
UI = ["type","principalId","arn","accountId","accessKeyId","userName"]
total = 0
for name in sorted(os.listdir(src)):
    if not name.endswith(".json"): continue
    with open(os.path.join(src, name)) as f:
        records = json.load(f)["Records"]
    with open(os.path.join(dst, name.replace(".json", ".ndjson")), "w") as out:
        for r in records:
            row = {k: r.get(k) for k in TOP}
            ui = r.get("userIdentity") or {}
            row["userIdentity"] = {k: ui.get(k) for k in UI}
            for k in ("requestParameters", "responseElements"):
                v = r.get(k)
                row[k] = None if v is None else json.dumps(v, separators=(",", ":"))
            out.write(json.dumps(row, separators=(",", ":")))
            out.write("\n")
    total += len(records)
    print(name, len(records), flush=True)
print("total", total)
