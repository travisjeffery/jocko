#!/usr/bin/env python3
import math
import re
import sys
import time
import urllib.request

metrics_url = sys.argv[1]
out_path = sys.argv[2]
poll_sec = max(0.2, float(sys.argv[3]) / 1000.0)
col_names = sys.argv[4:]

COUNTER_RE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{[^}]*\})?\s+([0-9eE.+_-]+)$")

# Dropwizard/Yammer Meter updates its 1-minute EWMA every 5 seconds with alpha = 1 - exp(-5/60).
ALPHA_5S = 1.0 - math.exp(-5.0 / 60.0)


def scrape():
    vals = {}
    with urllib.request.urlopen(metrics_url, timeout=2.0) as resp:
        for line in resp.read().decode("utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            m = COUNTER_RE.match(line)
            if m:
                try:
                    vals[m.group(1)] = float(m.group(2))
                except ValueError:
                    pass
    return vals


header = ",".join(['"time"'] + [f'"{c}"' for c in col_names])
with open(out_path, "w", buffering=1) as fh:
    fh.write(header + "\n")
    prev_t = time.monotonic()
    prev_in = None
    prev_out = None
    ewma_in = None
    ewma_out = None
    accum_t = 0.0
    accum_in = 0.0
    accum_out = 0.0

    while True:
        try:
            now = time.monotonic()
            m = scrape()
            cur_in = m["jocko_produce_bytes_total"]
            cur_out = m["jocko_fetch_bytes_total"]
            if prev_in is not None:
                dt = max(now - prev_t, 1e-3)
                d_in = max(0.0, cur_in - prev_in)
                d_out = max(0.0, cur_out - prev_out)
                accum_t += dt
                accum_in += d_in
                accum_out += d_out
                if accum_t >= 5.0:
                    inst_in = accum_in / accum_t
                    inst_out = accum_out / accum_t
                    ewma_in = inst_in if ewma_in is None else (ewma_in + ALPHA_5S * (inst_in - ewma_in))
                    ewma_out = inst_out if ewma_out is None else (ewma_out + ALPHA_5S * (inst_out - ewma_out))
                    accum_t = 0.0
                    accum_in = 0.0
                    accum_out = 0.0
                rate_in = ewma_in if ewma_in is not None else (accum_in / max(accum_t, 1.0))
                rate_out = ewma_out if ewma_out is not None else (accum_out / max(accum_t, 1.0))
            else:
                rate_in = 0.0
                rate_out = 0.0
            prev_t = now
            prev_in = cur_in
            prev_out = cur_out

            row_vals = [str(int(time.time() * 1000))]
            for col in col_names:
                if "BytesInPerSec" in col:
                    row_vals.append(f"{rate_in:.6f}")
                elif "BytesOutPerSec" in col:
                    row_vals.append(f"{rate_out:.6f}")
                elif "UnderReplicatedPartitions" in col:
                    row_vals.append(f"{m['jocko_under_replicated_partitions']:.6f}")
                else:
                    raise ValueError(f"Unsupported broker metric: {col}")
            fh.write(",".join(row_vals) + "\n")
        except Exception as exc:
            sys.exit(f"Failed to sample {metrics_url}: {exc}")
        time.sleep(poll_sec)
