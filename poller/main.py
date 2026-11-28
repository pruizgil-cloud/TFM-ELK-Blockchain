import json
import os
import time
import hashlib
from collections import deque, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests

INFURA_API_KEY = os.getenv("INFURA_API_KEY", "").strip()
ETHERSCAN_API_KEY = os.getenv("ETHERSCAN_API_KEY", "").strip()
LOGSTASH_URL = os.getenv("LOGSTASH_URL", "http://localhost:8080").rstrip("/")
STATE_FILE = Path(os.getenv("STATE_FILE", "/state/checkpoint.json"))
TELEMETRY_FILE = Path(os.getenv("TELEMETRY_FILE", "/state/telemetry.jsonl"))
POLL_SECONDS = float(os.getenv("POLL_SECONDS", "30"))
MAX_BLOCKS_PER_CYCLE = int(os.getenv("MAX_BLOCKS_PER_CYCLE", "3"))
CONFIRMATIONS = int(os.getenv("CONFIRMATIONS", "3"))
COMPARISON_EVERY_N_BLOCKS = int(os.getenv("COMPARISON_EVERY_N_BLOCKS", "1"))
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "20"))
ETHERSCAN_RPS = float(os.getenv("ETHERSCAN_RPS", "3.5"))
INFURA_RPS = float(os.getenv("INFURA_RPS", "5"))
ERC20_ENABLED = os.getenv("ERC20_ENABLED", "true").lower() in ("1", "true", "yes", "on")

ERC20_CONTRACTS = {x.strip().lower() for x in os.getenv("ERC20_CONTRACTS", "").split(",") if x.strip()}
ERC20_DEFAULT_DECIMALS = int(os.getenv("ERC20_DEFAULT_DECIMALS", "18"))
ALERT_LARGE_TRANSFER_THRESHOLD = float(os.getenv("ALERT_LARGE_TRANSFER_THRESHOLD", "100000"))
ALERT_ZERO_VALUE_ENABLED = os.getenv("ALERT_ZERO_VALUE_ENABLED", "true").lower() in ("1", "true", "yes", "on")
ALERT_BURST_COUNT = int(os.getenv("ALERT_BURST_COUNT", "10"))
ALERT_BURST_WINDOW_SECONDS = int(os.getenv("ALERT_BURST_WINDOW_SECONDS", "300"))
ALERT_BURST_ENABLED = os.getenv("ALERT_BURST_ENABLED", "true").lower() in ("1", "true", "yes", "on")
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
address_activity = defaultdict(deque)
ETHERSCAN_URL = "https://api.etherscan.io/v2/api"
INFURA_URL = f"https://mainnet.infura.io/v3/{INFURA_API_KEY}"

session = requests.Session()
last_request = {"etherscan": 0.0, "infura": 0.0}


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def write_telemetry(doc):
    TELEMETRY_FILE.parent.mkdir(parents=True, exist_ok=True)
    with TELEMETRY_FILE.open("a", encoding="utf-8") as f:
        f.write(json.dumps(doc, separators=(",", ":")) + "\n")


def send_event(doc, attempts=5):
    """Send one event. HTTP 202 from Logstash means accepted by input, not indexed yet."""
    for attempt in range(attempts):
        started = time.monotonic()
        try:
            response = session.post(
                LOGSTASH_URL,
                json=doc,
                headers={"Content-Type": "application/json"},
                timeout=REQUEST_TIMEOUT,
            )
            latency = (time.monotonic() - started) * 1000
            if response.status_code in (200, 201, 202, 204):
                write_telemetry({
                    "@timestamp": utcnow(), "event_type": "pipeline_metric",
                    "metric_name": "logstash_http_latency_ms", "value": round(latency, 2),
                    "success": True, "http_status": response.status_code
                })
                return True
            raise RuntimeError(f"Logstash HTTP {response.status_code}: {response.text[:200]}")
        except Exception as exc:
            if attempt == attempts - 1:
                write_telemetry({
                    "@timestamp": utcnow(), "event_type": "pipeline_error",
                    "service": "logstash", "success": False, "error": str(exc)[:500]
                })
                print(f"[ERROR] No se pudo enviar a Logstash: {exc}", flush=True)
                return False
            time.sleep(min(2 ** attempt, 30))
    return False


def rate_limit(provider):
    rps = ETHERSCAN_RPS if provider == "etherscan" else INFURA_RPS
    min_interval = 1.0 / max(rps, 0.1)
    elapsed = time.monotonic() - last_request[provider]
    if elapsed < min_interval:
        time.sleep(min_interval - elapsed)
    last_request[provider] = time.monotonic()


def rpc(method, params, attempts=5):
    for attempt in range(attempts):
        rate_limit("infura")
        started = time.monotonic()
        try:
            r = session.post(INFURA_URL, json={
                "jsonrpc": "2.0", "id": 1, "method": method, "params": params
            }, timeout=REQUEST_TIMEOUT)
            latency = (time.monotonic() - started) * 1000
            if r.status_code == 429 or r.status_code >= 500:
                raise RuntimeError(f"Infura HTTP {r.status_code}")
            r.raise_for_status()
            body = r.json()
            if body.get("error"):
                raise RuntimeError(f"Infura RPC error: {body['error']}")
            write_telemetry({
                "@timestamp": utcnow(), "event_type": "api_metric",
                "service": "infura", "method": method, "http_status": r.status_code,
                "latency_ms": round(latency, 2), "success": True, "retry_count": attempt
            })
            return body["result"]
        except Exception as exc:
            write_telemetry({
                "@timestamp": utcnow(), "event_type": "api_metric",
                "service": "infura", "method": method, "success": False,
                "latency_ms": (time.monotonic() - started) * 1000,
                "retry_count": attempt, "error": str(exc)[:300]
            })
            if attempt == attempts - 1:
                raise
            time.sleep(min(2 ** attempt, 30))


def etherscan_proxy(action, **params):
    """Etherscan V2 proxy endpoints may vary by plan/API version; fail visibly, never fake a match."""
    for attempt in range(5):
        rate_limit("etherscan")
        started = time.monotonic()
        query = {"chainid": "1", "module": "proxy", "action": action,
                 "apikey": ETHERSCAN_API_KEY, **params}
        try:
            r = session.get(ETHERSCAN_URL, params=query, timeout=REQUEST_TIMEOUT)
            latency = (time.monotonic() - started) * 1000
            if r.status_code == 429 or r.status_code >= 500:
                raise RuntimeError(f"Etherscan HTTP {r.status_code}")
            r.raise_for_status()
            body = r.json()
            result = body.get("result")
            if isinstance(result, dict) and result.get("message") == "NOTOK":
                raise RuntimeError(f"Etherscan NOTOK: {result}")
            if result is None or (isinstance(result, str) and result.lower().startswith("error")):
                raise RuntimeError(f"Etherscan respuesta inesperada: {body}")
            write_telemetry({
                "@timestamp": utcnow(), "event_type": "api_metric",
                "service": "etherscan", "method": action, "http_status": r.status_code,
                "latency_ms": round(latency, 2), "success": True, "retry_count": attempt
            })
            return result, latency
        except Exception as exc:
            write_telemetry({
                "@timestamp": utcnow(), "event_type": "api_metric",
                "service": "etherscan", "method": action, "success": False,
                "latency_ms": (time.monotonic() - started) * 1000,
                "retry_count": attempt, "error": str(exc)[:300]
            })
            if attempt == 4:
                raise
            time.sleep(min(2 ** attempt, 30))


def parse_hex(value):
    if not isinstance(value, str) or not value.startswith("0x"):
        raise ValueError(f"No es un entero hexadecimal: {value!r}")
    return int(value, 16)


def load_state():
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            print("[WARN] Checkpoint ilegible; se inicializará uno nuevo.", flush=True)
    return {"last_processed_block": None, "last_comparison_block": None}


def save_state(state):
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(STATE_FILE)


def normalize_block(block, source):
    timestamp = parse_hex(block["timestamp"])
    gas_used = parse_hex(block["gasUsed"])
    gas_limit = parse_hex(block["gasLimit"])
    base_fee = parse_hex(block.get("baseFeePerGas", "0x0"))
    return {
        "number": parse_hex(block["number"]),
        "hash": block["hash"].lower(),
        "parent_hash": block["parentHash"].lower(),
        "timestamp": timestamp,
        "gas_used": gas_used,
        "gas_limit": gas_limit,
        "transactions_count": len(block.get("transactions", [])),
        "miner": block.get("miner", "").lower(),
        "gas_utilization_pct": round(gas_used * 100 / gas_limit, 4) if gas_limit else 0,
        "base_fee_gwei": base_fee / 1e9,
        "source": source,
    }


def fetch_infura_block(number):
    result = rpc("eth_getBlockByNumber", [hex(number), False])
    if not result:
        raise RuntimeError(f"Infura no devolvió el bloque {number}")
    return normalize_block(result, "infura")


def fetch_etherscan_block(number):
    result, latency = etherscan_proxy(
        "eth_getBlockByNumber", tag=hex(number), boolean="false"
    )
    if not isinstance(result, dict):
        raise RuntimeError(f"Etherscan no devolvió un bloque JSON para {number}: {result!r}")
    return normalize_block(result, "etherscan"), latency


def emit_block(block):
    timestamp = datetime.fromtimestamp(block["timestamp"], timezone.utc).isoformat()
    return send_event({
        "@timestamp": timestamp,
        "event_type": "block",
        "network": "ethereum-mainnet",
        "chain_id": 1,
        "data_source": block["source"],
        "block": block,
    })


def compare_block(number):
    started = time.monotonic()
    try:
        infura = fetch_infura_block(number)
        etherscan, es_latency = fetch_etherscan_block(number)
        infura_latency = (time.monotonic() - started) * 1000 - es_latency
        hash_match = infura["hash"].lower() == etherscan["hash"].lower()
        gas_match = infura["gas_used"] == etherscan["gas_used"]
        timestamp_match = infura["timestamp"] == etherscan["timestamp"]
        comparison_id = f"1-{number}-{infura['hash']}"
        doc = {
            "@timestamp": datetime.now(timezone.utc).isoformat(),
            "event_type": "comparison",
            "network": "ethereum-mainnet",
            "comparison_id": comparison_id,
            "comparison": {
                "block_number": number,
                "hash_infura": infura["hash"],
                "hash_etherscan": etherscan["hash"],
                "hash_match": hash_match,
                "gas_used_infura": infura["gas_used"],
                "gas_used_etherscan": etherscan["gas_used"],
                "gas_used_match": gas_match,
                "timestamp_infura": infura["timestamp"],
                "timestamp_etherscan": etherscan["timestamp"],
                "timestamp_match": timestamp_match,
                "transactions_count_infura": infura["transactions_count"],
                "transactions_count_etherscan": etherscan["transactions_count"],
                "match": hash_match and gas_match and timestamp_match,
                "latency_ms_infura": max(0, round(infura_latency, 2)),
                "latency_ms_etherscan": round(es_latency, 2),
            }
        }
        ok = send_event(doc)
        print(f"[COMPARE] block={number} hash={hash_match} gas={gas_match} ts={timestamp_match}", flush=True)
        return ok
    except Exception as exc:
        write_telemetry({
            "@timestamp": utcnow(), "event_type": "comparison_error",
            "block_number": number, "success": False, "error": str(exc)[:500]
        })
        print(f"[WARN] Comparativa bloque {number} fallida: {exc}", flush=True)
        return False


def topic_address(topic):
    if not isinstance(topic, str) or len(topic) < 42:
        return ""
    return "0x" + topic[-40:].lower()


def decode_transfer_log(log):
    topics = log.get("topics") or []
    data = log.get("data", "0x")
    if len(topics) < 3 or not isinstance(data, str) or not data.startswith("0x"):
        return None
    contract = str(log.get("address", "")).lower()
    if ERC20_CONTRACTS and contract not in ERC20_CONTRACTS:
        return None
    try:
        raw_value = str(int(data, 16))
        decimals = ERC20_DEFAULT_DECIMALS
        
        for item in os.getenv("ERC20_TOKEN_DECIMALS", "").split(","):
            if ":" in item:
                address, dec = item.split(":", 1)
                if address.strip().lower() == contract:
                    decimals = int(dec.strip())
                    break
        if decimals < 0 or decimals > 36:
            decimals = ERC20_DEFAULT_DECIMALS
        amount = int(raw_value) / (10 ** decimals)
        block_number = parse_hex(log.get("blockNumber", "0x0"))
        timestamp = utcnow()
        transfer_id = f"1-{str(log.get('transactionHash','')).lower()}-{parse_hex(log.get('logIndex','0x0'))}"
        return {
            "@timestamp": timestamp, "event_type": "transfer", "network": "ethereum-mainnet",
            "chain_id": 1, "data_source": "infura_eth_getLogs", "transfer_id": transfer_id,
            "block_number": block_number, "block_hash": str(log.get("blockHash", "")).lower(),
            "transaction_hash": str(log.get("transactionHash", "")).lower(),
            "transaction_index": parse_hex(log.get("transactionIndex", "0x0")),
            "log_index": parse_hex(log.get("logIndex", "0x0")),
            "token": {"contract_address": contract, "decimals": decimals},
            "from": topic_address(topics[1]), "to": topic_address(topics[2]),
            "raw_value": raw_value, "token_amount": amount,
            "heuristics": {"large_transfer_threshold": ALERT_LARGE_TRANSFER_THRESHOLD}
        }
    except Exception as exc:
        print(f"[WARN] Log ERC-20 inválido ignorado: {exc}", flush=True)
        return None


def emit_transfer_alerts(transfer):
    """Emit explainable heuristic signals. These are indicators, not proof of fraud."""
    now = time.time()
    reasons = []
    amount = float(transfer.get("token_amount", 0))
    if amount >= ALERT_LARGE_TRANSFER_THRESHOLD:
        reasons.append({"rule": "large_transfer", "description": "Transferencia grande respecto al umbral configurable", "observed": amount, "threshold": ALERT_LARGE_TRANSFER_THRESHOLD})
    if ALERT_ZERO_VALUE_ENABLED and transfer.get("raw_value") == "0":
        reasons.append({"rule": "zero_value_transfer", "description": "Evento Transfer con valor cero; puede ser legítimo o no relevante"})
    if ALERT_BURST_ENABLED:
        for address in (transfer.get("from"), transfer.get("to")):
            if not address or address == "0x" + "0" * 40:
                continue
            events = address_activity[address]
            while events and now - events[0] > ALERT_BURST_WINDOW_SECONDS:
                events.popleft()
            events.append(now)
            if len(events) >= ALERT_BURST_COUNT:
                reasons.append({"rule": "address_transfer_burst", "description": "Actividad repetida de la dirección dentro de una ventana configurable", "address": address, "observed_count": len(events), "threshold": ALERT_BURST_COUNT, "window_seconds": ALERT_BURST_WINDOW_SECONDS})
    if reasons:
        alert = {
            "@timestamp": utcnow(), "event_type": "alert", "network": "ethereum-mainnet", "chain_id": 1,
            "alert": {"severity": "medium", "category": "erc20_heuristic", "status": "needs_review",
                      "is_proof_of_fraud": False,
                      "disclaimer": "Indicio heurístico para revisión; no demuestra fraude ni actividad ilícita.",
                      "rules": reasons, "rule_names": [x["rule"] for x in reasons]},
            "transfer": {"transaction_hash": transfer.get("transaction_hash"), "block_number": transfer.get("block_number"),
                         "log_index": transfer.get("log_index"), "contract_address": transfer.get("token", {}).get("contract_address"),
                         "from": transfer.get("from"), "to": transfer.get("to"), "token_amount": amount,
                         "token_decimals": transfer.get("token", {}).get("decimals")}
        }
        send_event(alert)
        print(f"[ALERT] rules={','.join(alert['alert']['rule_names'])} tx={transfer.get('transaction_hash')} (indicio, no prueba)", flush=True)


def ingest_erc20_block(number):
    if not ERC20_ENABLED:
        return
    
    params = [{"fromBlock": hex(number), "toBlock": hex(number), "topics": [TRANSFER_TOPIC]}]
    if ERC20_CONTRACTS:
        params[0]["address"] = sorted(ERC20_CONTRACTS)
    logs = rpc("eth_getLogs", params)
    if not isinstance(logs, list):
        raise RuntimeError(f"eth_getLogs devolvió una respuesta inesperada en bloque {number}")
    for log in logs:
        transfer = decode_transfer_log(log)
        if transfer is None:
            continue
        if send_event(transfer):
            emit_transfer_alerts(transfer)
        else:
            raise RuntimeError(f"No se pudo enviar transferencia {transfer.get('transfer_id')} a Logstash")

def main():
    if not INFURA_API_KEY or not ETHERSCAN_API_KEY:
        raise SystemExit("Configura INFURA_API_KEY y ETHERSCAN_API_KEY en .env")
    state = load_state()
    print("[INFO] Poller iniciado. Sin backfill histórico: ERC-20 comienza en la punta actual y continúa incrementalmente.", flush=True)
    print(f"[INFO] ERC20_ENABLED={ERC20_ENABLED}; contratos allowlist={len(ERC20_CONTRACTS) or 'todos los contratos que emitan Transfer'}; umbral transferencia={ALERT_LARGE_TRANSFER_THRESHOLD}", flush=True)

    while True:
        cycle_started = time.monotonic()
        try:
            head = parse_hex(rpc("eth_blockNumber", []))
            target = max(0, head - CONFIRMATIONS)
            last = state.get("last_processed_block")
            if last is None:
               
                last = max(0, target - 1)
                state["last_processed_block"] = last
                save_state(state)

            start = int(last) + 1
            end = min(target, start + MAX_BLOCKS_PER_CYCLE - 1)
            if start <= end:
                for number in range(start, end + 1):
                    infura_block = fetch_infura_block(number)
                    if not emit_block(infura_block):
                        raise RuntimeError(f"No se pudo enviar bloque {number}; checkpoint no avanzado")

                    
                    ingest_erc20_block(number)

                    
                    if (number % max(1, COMPARISON_EVERY_N_BLOCKS)) == 0:
                        compare_block(number)

                    state["last_processed_block"] = number
                    state["last_comparison_block"] = number
                    save_state(state)

            elapsed = time.monotonic() - cycle_started
            write_telemetry({
                "@timestamp": utcnow(), "event_type": "poller_metric",
                "service": "poller", "head_block": head, "target_block": target,
                "last_processed_block": state["last_processed_block"],
                "backlog_blocks": max(0, target - int(state["last_processed_block"])),
                "cycle_duration_ms": round(elapsed * 1000, 2),
                "success": True
            })
        except Exception as exc:
            print(f"[ERROR] Ciclo de ingesta: {exc}", flush=True)
            write_telemetry({
                "@timestamp": utcnow(), "event_type": "poller_error",
                "service": "poller", "success": False, "error": str(exc)[:500]
            })
        time.sleep(max(1, POLL_SECONDS))


if __name__ == "__main__":
    main()
