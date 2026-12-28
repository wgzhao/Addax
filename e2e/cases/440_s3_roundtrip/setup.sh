rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in_part1.csv" <<'CSV'
1,"alpha-中文",1.25,true,2024-02-29
2,"a,b",-3.5,false,1970-01-01
3,"quote""here",0.0,true,2026-06-15
CSV

cat >"$E2E_CASE_OUT/in_part2.csv" <<'CSV'
4,"",42.75,false,2038-01-19
5,<null>,<null>,<null>,<null>
6,"  padded  ",99.5,true,2025-01-02
CSV

python3 - "http://${S3_HOST}:${S3_PORT}" "$S3_REGION" "$S3_ACCESS_ID" "$S3_ACCESS_KEY" "$S3_BUCKET" <<'PY'
import datetime, hashlib, hmac, sys, urllib.error, urllib.parse, urllib.request, xml.etree.ElementTree as ET

endpoint, region, access_key, secret_key, bucket = sys.argv[1:6]
parsed = urllib.parse.urlparse(endpoint)
host = parsed.netloc
service = "s3"

def sign(key, msg):
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()

def s3_request(method, path, query="", payload=b""):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(payload).hexdigest()
    canon_headers = f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canon_req = "\n".join([method, path, query, canon_headers, signed_headers, payload_hash])
    cred_scope = f"{date_stamp}/{region}/{service}/aws4_request"
    str_to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, cred_scope, hashlib.sha256(canon_req.encode("utf-8")).hexdigest()])
    k_date = sign(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = sign(k_date, region)
    k_service = sign(k_region, service)
    k_signing = sign(k_service, "aws4_request")
    sig = hmac.new(k_signing, str_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    auth = f"AWS4-HMAC-SHA256 Credential={access_key}/{cred_scope}, SignedHeaders={signed_headers}, Signature={sig}"
    url = f"{endpoint}{path}" + (f"?{query}" if query else "")
    req = urllib.request.Request(url, data=payload if payload else None, method=method)
    req.add_header("Host", host)
    req.add_header("x-amz-content-sha256", payload_hash)
    req.add_header("x-amz-date", amz_date)
    req.add_header("Authorization", auth)
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()

status, body = s3_request("HEAD", f"/{bucket}")
if status == 404:
    st, bd = s3_request("PUT", f"/{bucket}")
    if st not in (200, 204, 409):
        raise SystemExit(f"create bucket failed: HTTP {st}: {bd!r}")
elif status not in (200, 204):
    raise SystemExit(f"head bucket failed: HTTP {status}: {body!r}")

token = ""
while True:
    params = {"list-type": "2", "prefix": "data/"}
    if token:
        params["continuation-token"] = token
    query = urllib.parse.urlencode(sorted(params.items()), quote_via=urllib.parse.quote)
    st, bd = s3_request("GET", f"/{bucket}", query=query)
    if st != 200:
        raise SystemExit(f"list objects failed: HTTP {st}: {bd!r}")
    root = ET.fromstring(bd)
    ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
    keys = [el.text for el in root.findall(".//s3:Contents/s3:Key", ns) if el.text]
    if not keys:
        keys = [el.text for el in root.findall(".//Contents/Key") if el.text]
    for key in keys:
        obj_path = "/" + bucket + "/" + urllib.parse.quote(key, safe="/-_.~")
        dst, dbd = s3_request("DELETE", obj_path)
        if dst not in (200, 204, 404):
            raise SystemExit(f"delete {key} failed: HTTP {dst}: {dbd!r}")
    trunc = root.find(".//s3:IsTruncated", ns)
    if trunc is None:
        trunc = root.find(".//IsTruncated")
    if trunc is not None and trunc.text == "true":
        nt = root.find(".//s3:NextContinuationToken", ns)
        if nt is None:
            nt = root.find(".//NextContinuationToken")
        token = nt.text if nt is not None and nt.text else ""
        if not token:
            break
    else:
        break
PY
